#!/usr/bin/env ruby
# frozen_string_literal: true

require 'json'
require 'time'
require_relative '../lib/vitaledge'

def rows_as_hashes(result)
    columns = result[:columns] || []
    (result[:rows] || []).map { |row| Hash[columns.zip(row)] }
end

client = VitalEdge.new.connect('localhost', 7443, 'basic_example')

caps = client.get_capabilities
puts "Protocol version : #{caps[:protocol_version]}"
puts "Parser versions  : #{caps[:parser_versions].join(', ')}"
puts "Prepared queries : #{caps[:prepared_query_supported]}"
puts

client.execute(
    "CREATE (a:Person {name: 'Alice', age: 30})\n" \
    "CREATE (b:Person {name: 'Bob', age: 52})\n" \
    "CREATE (c:Person {name: 'Charlie', age: 42})\n" \
    "CREATE (a)-[:KNOWS]->(b)"
)

result = client.execute('MATCH (p:Person) RETURN p LIMIT 5')
puts "Columns : #{result[:columns].inspect}"
result[:rows].each { |row| p row }

plan = client.explain(
    "MATCH (p1:Person)-[r:KNOWS]->(p2:Person)\n" \
    'RETURN p1, r, p2 LIMIT 10'
)
puts JSON.pretty_generate(JSON.parse(plan[:explain_json]))

query = <<~CYPHER
    MATCH (p:Person {name: $personName})
    RETURN p.name AS name, $thisYear - p.age AS year_of_birth
CYPHER

params = {
    personName: 'Bob',
    thisYear: Time.now.year
}

param_result = client.execute(query, params)
rows_as_hashes(param_result).each do |row|
    puts "#{row['name']} was born in #{row['year_of_birth']}"
end

client.execute('MATCH (p:Person) DETACH DELETE p')
