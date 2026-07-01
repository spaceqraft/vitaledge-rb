#!/usr/bin/env ruby
# frozen_string_literal: true

require 'csv'
require 'optparse'
require_relative '../lib/vitaledge'

FlowRecord = Struct.new(
  :flow_id,
  :timestamp,
  :source_ip,
  :destination_ip,
  :protocol,
  :packet_length,
  :duration_s,
  :source_port,
  :destination_port,
  :bytes_sent,
  :bytes_received,
  :flags,
  :flow_packets_per_s,
  :flow_bytes_per_s,
  :avg_packet_size,
  :total_fwd_packets,
  :total_bwd_packets,
  :fwd_header_length,
  :bwd_header_length,
  :sub_flow_fwd_bytes,
  :sub_flow_bwd_bytes,
  :inbound,
  :attack_type,
  :label,
  keyword_init: true
)

REQUIRED_COLUMNS = %w[
  Timestamp
  Source_IP
  Destination_IP
  Protocol
  Packet_Length
  Duration
  Source_Port
  Destination_Port
  Bytes_Sent
  Bytes_Received
  Flags
  Flow_Packets/s
  Flow_Bytes/s
  Avg_Packet_Size
  Total_Fwd_Packets
  Total_Bwd_Packets
  Fwd_Header_Length
  Bwd_Header_Length
  Sub_Flow_Fwd_Bytes
  Sub_Flow_Bwd_Bytes
  Inbound
  Attack_Type
  Label
].freeze

def parse_args
  options = {
    host: 'localhost',
    port: 7443,
    tenant: 'cyberthreat',
    batch_size: 250,
    threshold: 0.9,
    limit: 20
  }

  parser = OptionParser.new do |opts|
    opts.banner = 'Usage: ruby examples/advanced_cyber_threat_detection.rb --csv dataset.csv [options]'

    opts.on('--csv PATH', 'Path to cyber dataset CSV') { |v| options[:csv] = v }
    opts.on('--host HOST', 'VitalEdge host (default: localhost)') { |v| options[:host] = v }
    opts.on('--port PORT', Integer, 'VitalEdge gRPC port (default: 7443)') { |v| options[:port] = v }
    opts.on('--tenant TENANT', 'VitalEdge tenant (default: cyberthreat)') { |v| options[:tenant] = v }
    opts.on('--batch-size N', Integer, 'Ingest batch size (default: 250)') { |v| options[:batch_size] = v }
    opts.on('--threshold N', Float, 'Detection threshold (default: 0.9)') { |v| options[:threshold] = v }
    opts.on('--limit N', Integer, 'Rows to print in reports (default: 20)') { |v| options[:limit] = v }
  end

  parser.parse!

  if options[:csv].nil?
    warn parser.to_s
    exit 1
  end

  options
end

def parse_float(value)
  Float(value)
rescue StandardError
  0.0
end

def parse_int(value)
  Integer(Float(value))
rescue StandardError
  0
end

def rows_as_hashes(result)
  columns = result[:columns] || []
  (result[:rows] || []).map { |row| Hash[columns.zip(row)] }
end

def print_rows(title, rows)
  puts
  puts "=== #{title} ==="
  if rows.empty?
    puts '  (no rows)'
    return
  end
  rows.each { |r| puts "  #{r}" }
end

def load_records(csv_path)
  raise "CSV not found: #{csv_path}" unless File.exist?(csv_path)

  records = []

  CSV.foreach(csv_path, headers: true).with_index do |row, idx|
    if idx.zero?
      missing = REQUIRED_COLUMNS - row.headers
      raise "CSV missing required columns: #{missing.join(', ')}" unless missing.empty?
    end

    records << FlowRecord.new(
      flow_id: idx,
      timestamp: (row['Timestamp'] || '').strip,
      source_ip: (row['Source_IP'] || 'unknown').strip,
      destination_ip: (row['Destination_IP'] || 'unknown').strip,
      protocol: (row['Protocol'] || 'UNKNOWN').strip,
      packet_length: parse_float(row['Packet_Length']),
      duration_s: parse_float(row['Duration']),
      source_port: parse_int(row['Source_Port']),
      destination_port: parse_int(row['Destination_Port']),
      bytes_sent: parse_float(row['Bytes_Sent']),
      bytes_received: parse_float(row['Bytes_Received']),
      flags: (row['Flags'] || '').strip,
      flow_packets_per_s: parse_float(row['Flow_Packets/s']),
      flow_bytes_per_s: parse_float(row['Flow_Bytes/s']),
      avg_packet_size: parse_float(row['Avg_Packet_Size']),
      total_fwd_packets: parse_float(row['Total_Fwd_Packets']),
      total_bwd_packets: parse_float(row['Total_Bwd_Packets']),
      fwd_header_length: parse_float(row['Fwd_Header_Length']),
      bwd_header_length: parse_float(row['Bwd_Header_Length']),
      sub_flow_fwd_bytes: parse_float(row['Sub_Flow_Fwd_Bytes']),
      sub_flow_bwd_bytes: parse_float(row['Sub_Flow_Bwd_Bytes']),
      inbound: parse_int(row['Inbound']),
      attack_type: (row['Attack_Type'] || 'Unknown').strip,
      label: parse_int(row['Label'])
    )
  end

  records
end

def each_slice(items, size)
  return enum_for(:each_slice, items, size) unless block_given?

  i = 0
  while i < items.length
    yield items[i, size]
    i += size
  end
end

def reset_graph(client)
  client.execute('MATCH (n:Host|Flow) DETACH DELETE n')

  index_specs = [
    ['Host', 'ip'],
    ['Flow', 'protocol'],
    ['Flow', 'detected_malicious'],
    ['Flow', 'threat_score']
  ]

  index_specs.each do |schema, property|
    response = client.create_vertex_property_index(schema: schema, property: property, if_not_exists: true)
    state = response[:created] ? 'created' : 'already exists'
    puts "Index #{schema}.#{property}: #{state} (indexed_entities=#{response[:indexed_entities]})"
  rescue GRPC::BadStatus => e
    puts "Index #{schema}.#{property}: failed (#{e.class}: #{e.message})"
  end
end

def ingest_flows(client, records, batch_size)
  query = <<~CYPHER
    UNWIND $events AS e
    MERGE (src:Host {ip: e.source_ip})
    MERGE (dst:Host {ip: e.destination_ip})
    CREATE (f:Flow {
      flow_id: e.flow_id,
      timestamp: e.timestamp,
      protocol: e.protocol,
      flags: e.flags,
      packet_length: e.packet_length,
      duration_s: e.duration_s,
      source_port: e.source_port,
      destination_port: e.destination_port,
      bytes_sent: e.bytes_sent,
      bytes_received: e.bytes_received,
      flow_packets_per_s: e.flow_packets_per_s,
      flow_bytes_per_s: e.flow_bytes_per_s,
      avg_packet_size: e.avg_packet_size,
      total_fwd_packets: e.total_fwd_packets,
      total_bwd_packets: e.total_bwd_packets,
      fwd_header_length: e.fwd_header_length,
      bwd_header_length: e.bwd_header_length,
      sub_flow_fwd_bytes: e.sub_flow_fwd_bytes,
      sub_flow_bwd_bytes: e.sub_flow_bwd_bytes,
      inbound: e.inbound,
      attack_type: e.attack_type,
      label: e.label
    })
    MERGE (src)-[:SENT]->(f)
    MERGE (f)-[:TO]->(dst)
    MERGE (src)-[:COMMUNICATES_WITH]->(dst)
  CYPHER

  each_slice(records, batch_size).with_index(1) do |batch, i|
    payload = batch.map do |r|
      {
        flow_id: r.flow_id,
        timestamp: r.timestamp,
        source_ip: r.source_ip,
        destination_ip: r.destination_ip,
        protocol: r.protocol,
        packet_length: r.packet_length,
        duration_s: r.duration_s,
        source_port: r.source_port,
        destination_port: r.destination_port,
        bytes_sent: r.bytes_sent,
        bytes_received: r.bytes_received,
        flags: r.flags,
        flow_packets_per_s: r.flow_packets_per_s,
        flow_bytes_per_s: r.flow_bytes_per_s,
        avg_packet_size: r.avg_packet_size,
        total_fwd_packets: r.total_fwd_packets,
        total_bwd_packets: r.total_bwd_packets,
        fwd_header_length: r.fwd_header_length,
        bwd_header_length: r.bwd_header_length,
        sub_flow_fwd_bytes: r.sub_flow_fwd_bytes,
        sub_flow_bwd_bytes: r.sub_flow_bwd_bytes,
        inbound: r.inbound,
        attack_type: r.attack_type,
        label: r.label
      }
    end

    client.execute(query, { events: payload })
    puts "Ingest batch #{i}: rows=#{batch.length}"
  end
end

def score_threats(client, threshold)
  query = <<~CYPHER
    MATCH (f:Flow)
    WITH
      f.protocol AS protocol,
      avg(f.bytes_sent) AS mean_bytes_sent,
      stDev(f.bytes_sent) AS stdev_bytes_sent,
      avg(f.bytes_received) AS mean_bytes_received,
      stDev(f.bytes_received) AS stdev_bytes_received,
      avg(f.flow_packets_per_s) AS mean_pps,
      stDev(f.flow_packets_per_s) AS stdev_pps,
      avg(f.flow_bytes_per_s) AS mean_bps,
      stDev(f.flow_bytes_per_s) AS stdev_bps,
      avg(f.packet_length) AS mean_packet_length,
      stDev(f.packet_length) AS stdev_packet_length
    MATCH (f:Flow)
    WHERE f.protocol = protocol
    WITH
      f,
      abs((f.bytes_sent - mean_bytes_sent) / stdev_bytes_sent) AS z_bytes_sent,
      abs((f.bytes_received - mean_bytes_received) / stdev_bytes_received) AS z_bytes_received,
      abs((f.flow_packets_per_s - mean_pps) / stdev_pps) AS z_pps,
      abs((f.flow_bytes_per_s - mean_bps) / stdev_bps) AS z_bps,
      abs((f.packet_length - mean_packet_length) / stdev_packet_length) AS z_packet_length
    WITH f, (z_bytes_sent + z_bytes_received + z_pps + z_bps + z_packet_length) / 5.0 AS threat_score
    SET f.threat_score = threat_score,
        f.detected_malicious = CASE WHEN threat_score >= $threshold THEN true ELSE false END,
        f.model_version = 'vitaledge-rulegraph-v3-cypher-anomaly'
    RETURN count(f) AS updated_flows
  CYPHER

  rows = rows_as_hashes(client.execute(query, { threshold: threshold }))
  puts "Threat scoring updated flows: #{rows.dig(0, 'updated_flows') || 0}"
end

def run_hunting_queries(client, limit)
  query = <<~CYPHER
    MATCH (src:Host)-[:SENT]->(f:Flow)
    WHERE f.detected_malicious = true
    RETURN 'Top Suspicious Sources' AS report,
           src.ip AS source_ip,
           null AS destination_ip,
           count(f) AS suspicious_flows,
           null AS inbound_suspicious_flows,
           null AS distinct_targets,
           null AS distinct_ports,
           null AS distinct_sources,
           avg(f.threat_score) AS avg_score,
           max(f.threat_score) AS max_score
    ORDER BY suspicious_flows DESC, avg_score DESC
    LIMIT $limit_value
    UNION ALL
    MATCH (src:Host)-[:SENT]->(f:Flow)-[:TO]->(dst:Host)
    WHERE f.detected_malicious = true
    WITH src,
         count(f) AS suspicious_flows,
         count(DISTINCT dst.ip) AS distinct_targets,
         count(DISTINCT f.destination_port) AS distinct_ports,
         avg(f.threat_score) AS avg_score
    WHERE suspicious_flows >= 8 AND distinct_targets >= 4 AND distinct_ports >= 3
    RETURN 'Possible Lateral Movement' AS report,
           src.ip AS source_ip,
           null AS destination_ip,
           suspicious_flows,
           null AS inbound_suspicious_flows,
           distinct_targets,
           distinct_ports,
           null AS distinct_sources,
           avg_score AS avg_score,
           null AS max_score
    ORDER BY distinct_targets DESC, avg_score DESC
    LIMIT $limit_value
    UNION ALL
    MATCH (src:Host)-[:SENT]->(f:Flow)-[:TO]->(dst:Host)
    WHERE f.detected_malicious = true
    RETURN 'Destination Concentration' AS report,
           null AS source_ip,
           dst.ip AS destination_ip,
           null AS suspicious_flows,
           count(f) AS inbound_suspicious_flows,
           null AS distinct_targets,
           null AS distinct_ports,
           count(DISTINCT src.ip) AS distinct_sources,
           avg(f.threat_score) AS avg_score,
           null AS max_score
    ORDER BY inbound_suspicious_flows DESC, distinct_sources DESC
    LIMIT $limit_value
  CYPHER

  rows = rows_as_hashes(client.execute(query, { limit_value: [1, limit.to_i].max }))

  grouped = {
    'Top Suspicious Sources' => [],
    'Possible Lateral Movement' => [],
    'Destination Concentration' => []
  }

  rows.each { |row| grouped[row['report']] << row if grouped.key?(row['report']) }

  print_rows('Top Suspicious Sources', grouped['Top Suspicious Sources'])
  print_rows('Possible Lateral Movement', grouped['Possible Lateral Movement'])
  print_rows('Destination Concentration', grouped['Destination Concentration'])
end

def evaluate_against_labels(client, limit)
  confusion_query = <<~CYPHER
    MATCH (f:Flow)
    RETURN
      sum(CASE WHEN f.detected_malicious = true AND f.label = 1 THEN 1 ELSE 0 END) AS tp,
      sum(CASE WHEN f.detected_malicious = true AND f.label = 0 THEN 1 ELSE 0 END) AS fp,
      sum(CASE WHEN f.detected_malicious = false AND f.label = 1 THEN 1 ELSE 0 END) AS fn,
      sum(CASE WHEN f.detected_malicious = false AND f.label = 0 THEN 1 ELSE 0 END) AS tn
  CYPHER

  confusion_rows = rows_as_hashes(client.execute(confusion_query))
  confusion = []
  unless confusion_rows.empty?
    row = confusion_rows.first
    tp = row['tp'].to_i
    fp = row['fp'].to_i
    fn = row['fn'].to_i
    tn = row['tn'].to_i
    precision = (tp + fp).zero? ? 0.0 : (tp.to_f / (tp + fp))
    recall = (tp + fn).zero? ? 0.0 : (tp.to_f / (tp + fn))
    f1 = (2 * tp + fp + fn).zero? ? 0.0 : ((2.0 * tp) / (2 * tp + fp + fn))
    confusion << {
      tp: tp,
      fp: fp,
      fn: fn,
      tn: tn,
      precision: precision.round(4),
      recall: recall.round(4),
      f1: f1.round(4)
    }
  end

  attack_query = <<~CYPHER
    MATCH (f:Flow)
    RETURN f.attack_type AS attack_type,
           count(*) AS total,
           sum(CASE WHEN f.label = 1 THEN 1 ELSE 0 END) AS labeled_malicious,
           sum(CASE WHEN f.detected_malicious = true THEN 1 ELSE 0 END) AS detected_malicious,
           avg(f.threat_score) AS avg_score
    ORDER BY avg_score DESC
  CYPHER

  breakdown = rows_as_hashes(client.execute(attack_query)).first([1, limit.to_i].max).map do |row|
    total = row['total'].to_i
    detected = row['detected_malicious'].to_i
    row.merge('detected_rate' => (total.zero? ? 0.0 : (detected.to_f / total).round(4)))
  end

  print_rows('Evaluation vs Held-Out Labels', confusion)
  print_rows('Attack-Type Comparison (Post-Hoc Only)', breakdown)
end

def main
  args = parse_args
  records = load_records(args[:csv])

  if records.empty?
    warn 'No rows found in CSV'
    exit 1
  end

  puts "Loaded #{records.length} flow rows from #{args[:csv]}"

  client = VitalEdge.new.connect(args[:host], args[:port], args[:tenant])

  puts 'Resetting graph and ensuring indexes...'
  reset_graph(client)

  puts 'Ingesting flow data...'
  ingest_flows(client, records, args[:batch_size])

  puts 'Scoring threats in VitalEdge (Attack_Type and Label excluded from scoring)...'
  score_threats(client, args[:threshold])

  run_hunting_queries(client, args[:limit])
  evaluate_against_labels(client, args[:limit])
end

main if __FILE__ == $PROGRAM_NAME
