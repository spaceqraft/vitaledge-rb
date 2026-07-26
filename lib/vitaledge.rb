# frozen_string_literal: true

$LOAD_PATH.unshift(__dir__) unless $LOAD_PATH.include?(__dir__)

require 'grpc'
require 'ddl_pb'
require 'ddl_services_pb'
require 'dml_pb'
require 'dml_services_pb'

class VitalEdge
  attr_reader :ddl_client, :dml_client, :tenant

  def initialize
    @ddl_client = nil
    @dml_client = nil
    @tenant = ''
    @metadata = {}
    @default_timeout = nil
  end

  def connect(host, port, tenant = nil, timeout: nil)
    target = "#{host}:#{port}"
    @tenant = tenant.to_s
    @default_timeout = timeout
    @metadata = @tenant.empty? ? {} : { 'tenant' => @tenant }

    channel_args = {
      'grpc.ssl_target_name_override' => host,
      'grpc.default_authority' => host
    }

    @ddl_client = Vitaledge::V1::DdlService::Stub.new(
      target,
      :this_channel_is_insecure,
      channel_args: channel_args
    )
    @dml_client = Vitaledge::V1::DmlService::Stub.new(
      target,
      :this_channel_is_insecure,
      channel_args: channel_args
    )

    self
  end

  def get_capabilities(timeout: nil)
    ensure_connected!

    response = @dml_client.get_capabilities(
      Vitaledge::V1::CapabilitiesRequest.new,
      metadata: @metadata,
      deadline: rpc_deadline(timeout)
    )

    {
      protocol_version: response.protocol_version,
      parser_versions: response.parser_versions,
      ir_versions: response.ir_versions,
      prepared_query_supported: response.prepared_query_supported,
      parameter_binding: response.parameter_binding,
      index_ddl_supported: response.index_ddl_supported,
      max_write_batch_bytes: response.max_write_batch_bytes,
      configured_max_write_batch_bytes: response.configured_max_write_batch_bytes,
      effective_max_write_batch_bytes: response.effective_max_write_batch_bytes,
      max_write_batch_bytes_tuned: response.max_write_batch_bytes_tuned,
      strict_variant_dispatch_supported: response.strict_variant_dispatch_supported
    }
  end

  def execute(query, params = nil, options = nil, timeout: nil)
    ensure_connected!

    request = build_query_request(query, params, options)
    response = @dml_client.execute(
      request,
      metadata: @metadata,
      deadline: rpc_deadline(timeout)
    )

    query_response_to_h(response)
  end

  def explain(query, timeout: nil)
    ensure_connected!

    request = Vitaledge::V1::QueryRequest.new(
      tenant: @tenant,
      input: Vitaledge::V1::QueryInput.new(cypher: query)
    )

    response = @dml_client.explain(
      request,
      metadata: @metadata,
      deadline: rpc_deadline(timeout)
    )

    {
      explain_json: response.explain_json,
      stats: query_stats_to_h(response.stats),
      warnings: diagnostics_to_a(response.warnings)
    }
  end

  def create_vertex_property_index(schema:, property:, if_not_exists: false, timeout: nil)
    ensure_connected!

    request = Vitaledge::V1::CreateVertexPropertyIndexRequest.new(
      tenant: @tenant,
      schema: schema,
      property: property,
      if_not_exists: !!if_not_exists
    )

    response = @ddl_client.create_vertex_property_index(
      request,
      metadata: @metadata,
      deadline: rpc_deadline(timeout)
    )

    {
      created: response.created,
      indexed_entities: response.indexed_entities
    }
  end

  def create_edge_property_index(schema:, property:, if_not_exists: false, timeout: nil)
    ensure_connected!

    request = Vitaledge::V1::CreateEdgePropertyIndexRequest.new(
      tenant: @tenant,
      schema: schema,
      property: property,
      if_not_exists: !!if_not_exists
    )

    response = @ddl_client.create_edge_property_index(
      request,
      metadata: @metadata,
      deadline: rpc_deadline(timeout)
    )

    {
      created: response.created,
      indexed_entities: response.indexed_entities
    }
  end

  def create_vertex_identity(schema:, properties:, if_not_exists: false, timeout: nil)
    ensure_connected!

    request = Vitaledge::V1::CreateVertexIdentityConfigRequest.new(
      tenant: @tenant,
      schema: schema,
      identity_properties: properties,
      if_not_exists: !!if_not_exists
    )

    response = @ddl_client.create_vertex_identity(
      request,
      metadata: @metadata,
      deadline: rpc_deadline(timeout)
    )

    {
      created: response.created,
    }
  end

  def create_edge_identity(schema:, properties:, if_not_exists: false, timeout: nil)
    ensure_connected!

    request = Vitaledge::V1::CreateEdgeIdentityConfigRequest.new(
      tenant: @tenant,
      schema: schema,
      identity_properties: properties,
      if_not_exists: !!if_not_exists
    )

    response = @ddl_client.create_edge_identity(
      request,
      metadata: @metadata,
      deadline: rpc_deadline(timeout)
    )

    {
      created: response.created,
    }
  end

  private

  def ensure_connected!
    return if @ddl_client && @dml_client

    raise 'Not connected. Call connect(host, port, tenant) first.'
  end

  def rpc_deadline(timeout)
    timeout_seconds = timeout || @default_timeout
    return nil if timeout_seconds.nil?

    Time.now + timeout_seconds
  end

  def build_query_request(query, params, options)
    request = Vitaledge::V1::QueryRequest.new(
      tenant: @tenant,
      input: Vitaledge::V1::QueryInput.new(cypher: query)
    )

    if options.is_a?(Hash)
      request.options = build_request_options(options)
    end

    if params.is_a?(Hash)
      params.each do |key, value|
        request.parameters[key.to_s] = to_proto_value(value)
      end
    end

    request
  end

  def build_request_options(options)
    request_options = Vitaledge::V1::RequestOptions.new

    set_bool_option(request_options, :read_only, options, :read_only, :readOnly)
    set_bool_option(request_options, :include_stats, options, :include_stats, :includeStats)
    set_bool_option(request_options, :include_warnings, options, :include_warnings, :includeWarnings)
    set_bool_option(
      request_options,
      :allow_fallback_to_cypher,
      options,
      :allow_fallback_to_cypher,
      :allowFallbackToCypher
    )
    set_bool_option(
      request_options,
      :strict_variant_dispatch,
      options,
      :strict_variant_dispatch,
      :strictVariantDispatch
    )

    request_options
  end

  def set_bool_option(target, field, source, *keys)
    value = fetch_any(source, keys)
    return if value.nil?

    target.public_send("#{field}=", !!value)
  end

  def fetch_any(hash, keys)
    keys.each do |key|
      return hash[key] if hash.key?(key)

      string_key = key.to_s
      return hash[string_key] if hash.key?(string_key)
    end

    nil
  end

  def to_proto_value(value)
    case value
    when nil
      Vitaledge::V1::Value.new(null_value: Vitaledge::V1::NullValue.new)
    when TrueClass, FalseClass
      Vitaledge::V1::Value.new(bool_value: value)
    when Integer
      Vitaledge::V1::Value.new(int_value: value)
    when Float
      Vitaledge::V1::Value.new(double_value: value)
    when String
      if value.encoding == Encoding::BINARY
        Vitaledge::V1::Value.new(bytes_value: value)
      else
        Vitaledge::V1::Value.new(string_value: value)
      end
    when Array
      Vitaledge::V1::Value.new(
        list_value: Vitaledge::V1::ListValue.new(values: value.map { |item| to_proto_value(item) })
      )
    when Hash
      values = {}
      value.each do |k, v|
        values[k.to_s] = to_proto_value(v)
      end
      Vitaledge::V1::Value.new(
        map_value: Vitaledge::V1::MapValue.new(values: values)
      )
    else
      raise TypeError, "Unsupported parameter type: #{value.class}"
    end
  end

  def from_proto_value(value)
    return nil if value.nil?

    case value.kind
    when :bool_value
      value.bool_value
    when :int_value
      value.int_value
    when :double_value
      value.double_value
    when :string_value
      value.string_value
    when :bytes_value
      value.bytes_value
    when :list_value
      value.list_value.values.map { |item| from_proto_value(item) }
    when :map_value
      out = {}
      value.map_value.values.each do |k, v|
        out[k] = from_proto_value(v)
      end
      out
    when :null_value
      nil
    else
      nil
    end
  end

  def query_response_to_h(response)
    columns = response.columns
    rows = response.rows.map do |row|
      columns.map { |column| from_proto_value(row.values[column]) }
    end

    {
      columns: columns,
      rows: rows,
      stats: query_stats_to_h(response.stats),
      warnings: diagnostics_to_a(response.warnings)
    }
  end

  def query_stats_to_h(stats)
    return {} if stats.nil?

    {
      rows_returned: stats.rows_returned,
      duration_ms: stats.duration_ms,
      configured_max_write_batch_bytes: stats.configured_max_write_batch_bytes,
      effective_max_write_batch_bytes: stats.effective_max_write_batch_bytes,
      max_write_batch_bytes_tuned: stats.max_write_batch_bytes_tuned
    }
  end

  def diagnostics_to_a(warnings)
    warnings.map do |warning|
      {
        code: warning.code,
        message: warning.message
      }
    end
  end
end
