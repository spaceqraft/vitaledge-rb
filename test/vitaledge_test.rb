# frozen_string_literal: true

require 'minitest/autorun'
require_relative '../lib/vitaledge'

class FakeDmlClient
  attr_accessor :get_capabilities_response, :execute_response, :explain_response
  attr_accessor :get_capabilities_error, :execute_error, :explain_error

  attr_reader :last_get_capabilities_request, :last_get_capabilities_kwargs
  attr_reader :last_execute_request, :last_execute_kwargs
  attr_reader :last_explain_request, :last_explain_kwargs

  def get_capabilities(request, **kwargs)
    @last_get_capabilities_request = request
    @last_get_capabilities_kwargs = kwargs
    raise @get_capabilities_error if @get_capabilities_error

    @get_capabilities_response || Vitaledge::V1::CapabilitiesResponse.new
  end

  def execute(request, **kwargs)
    @last_execute_request = request
    @last_execute_kwargs = kwargs
    raise @execute_error if @execute_error

    @execute_response || Vitaledge::V1::QueryResponse.new
  end

  def explain(request, **kwargs)
    @last_explain_request = request
    @last_explain_kwargs = kwargs
    raise @explain_error if @explain_error

    @explain_response || Vitaledge::V1::ExplainResponse.new
  end
end

class FakeDdlClient
  attr_accessor :vertex_response, :edge_response
  attr_accessor :vertex_error, :edge_error

  attr_reader :last_vertex_request, :last_vertex_kwargs
  attr_reader :last_edge_request, :last_edge_kwargs

  def create_vertex_property_index(request, **kwargs)
    @last_vertex_request = request
    @last_vertex_kwargs = kwargs
    raise @vertex_error if @vertex_error

    @vertex_response || Vitaledge::V1::CreateVertexPropertyIndexResponse.new
  end

  def create_edge_property_index(request, **kwargs)
    @last_edge_request = request
    @last_edge_kwargs = kwargs
    raise @edge_error if @edge_error

    @edge_response || Vitaledge::V1::CreateEdgePropertyIndexResponse.new
  end
end

class VitalEdgeTest < Minitest::Test
  def setup
    @client = VitalEdge.new
    @fake_ddl = FakeDdlClient.new
    @fake_dml = FakeDmlClient.new
  end

  def test_methods_raise_when_not_connected
    error = assert_raises(RuntimeError) { @client.get_capabilities }
    assert_match('Not connected', error.message)

    error = assert_raises(RuntimeError) { @client.execute('MATCH (n) RETURN n') }
    assert_match('Not connected', error.message)

    error = assert_raises(RuntimeError) { @client.explain('MATCH (n) RETURN n') }
    assert_match('Not connected', error.message)

    error = assert_raises(RuntimeError) do
      @client.create_vertex_property_index(schema: 'Movie', property: 'movie_id')
    end
    assert_match('Not connected', error.message)

    error = assert_raises(RuntimeError) do
      @client.create_edge_property_index(schema: 'RATED', property: 'rating')
    end
    assert_match('Not connected', error.message)
  end

  def test_connect_initializes_stubs_and_metadata
    ddl_ctor_args = nil
    dml_ctor_args = nil

    with_stubbed_constructor(Vitaledge::V1::DdlService::Stub, lambda { |*args, **kwargs|
      ddl_ctor_args = [args, kwargs]
      @fake_ddl
    }) do
      with_stubbed_constructor(Vitaledge::V1::DmlService::Stub, lambda { |*args, **kwargs|
        dml_ctor_args = [args, kwargs]
        @fake_dml
      }) do
        returned = @client.connect('localhost', 7443, 'tenant_a')
        assert_same(@client, returned)
      end
    end

    assert_same(@fake_ddl, @client.ddl_client)
    assert_same(@fake_dml, @client.dml_client)
    assert_equal('tenant_a', @client.tenant)

    assert_equal(['localhost:7443', :this_channel_is_insecure], ddl_ctor_args[0])
    assert_equal(
      {
        channel_args: {
          'grpc.ssl_target_name_override' => 'localhost',
          'grpc.default_authority' => 'localhost'
        }
      },
      ddl_ctor_args[1]
    )

    assert_equal(['localhost:7443', :this_channel_is_insecure], dml_ctor_args[0])
    assert_equal(
      {
        channel_args: {
          'grpc.ssl_target_name_override' => 'localhost',
          'grpc.default_authority' => 'localhost'
        }
      },
      dml_ctor_args[1]
    )
  end

  def test_get_capabilities_maps_response_fields
    connect_fake_clients

    @fake_dml.get_capabilities_response = Vitaledge::V1::CapabilitiesResponse.new(
      protocol_version: '1.2.3',
      parser_versions: ['cypher-v1'],
      ir_versions: ['ir-v2'],
      prepared_query_supported: true,
      parameter_binding: 'named',
      index_ddl_supported: true,
      max_write_batch_bytes: 10,
      configured_max_write_batch_bytes: 20,
      effective_max_write_batch_bytes: 30,
      max_write_batch_bytes_tuned: true,
      strict_variant_dispatch_supported: true
    )

    result = @client.get_capabilities

    assert_equal('1.2.3', result[:protocol_version])
    assert_equal(['cypher-v1'], result[:parser_versions])
    assert_equal(['ir-v2'], result[:ir_versions])
    assert_equal(true, result[:prepared_query_supported])
    assert_equal('named', result[:parameter_binding])
    assert_equal(true, result[:index_ddl_supported])
    assert_equal(10, result[:max_write_batch_bytes])
    assert_equal(20, result[:configured_max_write_batch_bytes])
    assert_equal(30, result[:effective_max_write_batch_bytes])
    assert_equal(true, result[:max_write_batch_bytes_tuned])
    assert_equal(true, result[:strict_variant_dispatch_supported])

    assert_instance_of(Vitaledge::V1::CapabilitiesRequest, @fake_dml.last_get_capabilities_request)
    assert_equal({ 'tenant' => 'tenant_a' }, @fake_dml.last_get_capabilities_kwargs[:metadata])
  end

  def test_execute_builds_request_with_params_and_options
    connect_fake_clients

    @fake_dml.execute_response = Vitaledge::V1::QueryResponse.new(
      columns: ['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'],
      rows: [
        Vitaledge::V1::Row.new(
          values: {
            'a' => Vitaledge::V1::Value.new(bool_value: true),
            'b' => Vitaledge::V1::Value.new(int_value: 7),
            'c' => Vitaledge::V1::Value.new(double_value: 7.5),
            'd' => Vitaledge::V1::Value.new(string_value: 'ok'),
            'e' => Vitaledge::V1::Value.new(bytes_value: "\x01\x02".b),
            'f' => Vitaledge::V1::Value.new(
              list_value: Vitaledge::V1::ListValue.new(
                values: [
                  Vitaledge::V1::Value.new(int_value: 1),
                  Vitaledge::V1::Value.new(string_value: 'two')
                ]
              )
            ),
            'g' => Vitaledge::V1::Value.new(
              map_value: Vitaledge::V1::MapValue.new(
                values: {
                  'k' => Vitaledge::V1::Value.new(string_value: 'v')
                }
              )
            ),
            'h' => Vitaledge::V1::Value.new(null_value: Vitaledge::V1::NullValue.new)
          }
        )
      ],
      stats: Vitaledge::V1::QueryStats.new(
        rows_returned: 1,
        duration_ms: 12,
        configured_max_write_batch_bytes: 100,
        effective_max_write_batch_bytes: 110,
        max_write_batch_bytes_tuned: true
      ),
      warnings: [
        Vitaledge::V1::Diagnostic.new(code: 'W1', message: 'warn')
      ]
    )

    options = {
      readOnly: true,
      include_stats: true,
      includeWarnings: true,
      allow_fallback_to_cypher: false,
      strictVariantDispatch: true
    }
    params = {
      bool_v: true,
      int_v: 2,
      float_v: 3.5,
      string_v: 'hello',
      bytes_v: "\xAA".b,
      list_v: [1, 'x'],
      map_v: { nested: false },
      null_v: nil
    }

    result = @client.execute('RETURN 1', params, options)

    assert_equal(['a', 'b', 'c', 'd', 'e', 'f', 'g', 'h'], result[:columns])
    assert_equal([[true, 7, 7.5, 'ok', "\x01\x02".b, [1, 'two'], { 'k' => 'v' }, nil]], result[:rows])
    assert_equal(1, result[:stats][:rows_returned])
    assert_equal(12, result[:stats][:duration_ms])
    assert_equal(100, result[:stats][:configured_max_write_batch_bytes])
    assert_equal(110, result[:stats][:effective_max_write_batch_bytes])
    assert_equal(true, result[:stats][:max_write_batch_bytes_tuned])
    assert_equal([{ code: 'W1', message: 'warn' }], result[:warnings])

    request = @fake_dml.last_execute_request
    assert_equal('tenant_a', request.tenant)
    assert_equal('RETURN 1', request.input.cypher)

    assert_equal(true, request.options.read_only)
    assert_equal(true, request.options.include_stats)
    assert_equal(true, request.options.include_warnings)
    assert_equal(false, request.options.allow_fallback_to_cypher)
    assert_equal(true, request.options.strict_variant_dispatch)

    assert_equal(:bool_value, request.parameters['bool_v'].kind)
    assert_equal(:int_value, request.parameters['int_v'].kind)
    assert_equal(:double_value, request.parameters['float_v'].kind)
    assert_equal(:string_value, request.parameters['string_v'].kind)
    assert_equal(:bytes_value, request.parameters['bytes_v'].kind)
    assert_equal(:list_value, request.parameters['list_v'].kind)
    assert_equal(:map_value, request.parameters['map_v'].kind)
    assert_equal(:null_value, request.parameters['null_v'].kind)

    assert_equal({ 'tenant' => 'tenant_a' }, @fake_dml.last_execute_kwargs[:metadata])
  end

  def test_explain_maps_response
    connect_fake_clients

    @fake_dml.explain_response = Vitaledge::V1::ExplainResponse.new(
      explain_json: '{"plan":"ok"}',
      stats: Vitaledge::V1::QueryStats.new(rows_returned: 0, duration_ms: 5),
      warnings: [Vitaledge::V1::Diagnostic.new(code: 'I1', message: 'info')]
    )

    result = @client.explain('EXPLAIN MATCH (n) RETURN n')

    assert_equal('{"plan":"ok"}', result[:explain_json])
    assert_equal(0, result[:stats][:rows_returned])
    assert_equal(5, result[:stats][:duration_ms])
    assert_equal([{ code: 'I1', message: 'info' }], result[:warnings])

    assert_equal('EXPLAIN MATCH (n) RETURN n', @fake_dml.last_explain_request.input.cypher)
    assert_equal({ 'tenant' => 'tenant_a' }, @fake_dml.last_explain_kwargs[:metadata])
  end

  def test_create_vertex_property_index_builds_request_and_maps_response
    connect_fake_clients

    @fake_ddl.vertex_response = Vitaledge::V1::CreateVertexPropertyIndexResponse.new(
      created: true,
      indexed_entities: 42
    )

    result = @client.create_vertex_property_index(
      schema: 'Movie',
      property: 'movie_id',
      if_not_exists: true
    )

    assert_equal({ created: true, indexed_entities: 42 }, result)

    request = @fake_ddl.last_vertex_request
    assert_equal('tenant_a', request.tenant)
    assert_equal('Movie', request.schema)
    assert_equal('movie_id', request.property)
    assert_equal(true, request.if_not_exists)
  end

  def test_create_edge_property_index_builds_request_and_maps_response
    connect_fake_clients

    @fake_ddl.edge_response = Vitaledge::V1::CreateEdgePropertyIndexResponse.new(
      created: false,
      indexed_entities: 7
    )

    result = @client.create_edge_property_index(
      schema: 'RATED',
      property: 'rating',
      if_not_exists: false
    )

    assert_equal({ created: false, indexed_entities: 7 }, result)

    request = @fake_ddl.last_edge_request
    assert_equal('tenant_a', request.tenant)
    assert_equal('RATED', request.schema)
    assert_equal('rating', request.property)
    assert_equal(false, request.if_not_exists)
  end

  def test_execute_raises_for_unsupported_parameter_type
    connect_fake_clients

    error = assert_raises(TypeError) do
      @client.execute('RETURN $x', { x: Object.new })
    end

    assert_match('Unsupported parameter type', error.message)
  end

  def test_grpc_errors_are_propagated
    connect_fake_clients

    @fake_dml.execute_error = StandardError.new('boom')
    error = assert_raises(StandardError) { @client.execute('RETURN 1') }
    assert_equal('boom', error.message)

    @fake_ddl.vertex_error = StandardError.new('ddl boom')
    error = assert_raises(StandardError) do
      @client.create_vertex_property_index(schema: 'Movie', property: 'movie_id')
    end
    assert_equal('ddl boom', error.message)
  end

  def test_deadline_uses_timeout_arg
    connect_fake_clients

    start = Time.now
    @client.get_capabilities(timeout: 2)
    deadline = @fake_dml.last_get_capabilities_kwargs[:deadline]

    assert_instance_of(Time, deadline)
    assert_operator(deadline, :>=, start + 1)
    assert_operator(deadline, :<=, start + 3)
  end

  def test_deadline_uses_default_timeout_from_connect
    with_stubbed_constructor(Vitaledge::V1::DdlService::Stub, @fake_ddl) do
      with_stubbed_constructor(Vitaledge::V1::DmlService::Stub, @fake_dml) do
        @client.connect('localhost', 7443, 'tenant_a', timeout: 3)
      end
    end

    start = Time.now
    @client.get_capabilities
    deadline = @fake_dml.last_get_capabilities_kwargs[:deadline]

    assert_instance_of(Time, deadline)
    assert_operator(deadline, :>=, start + 2)
    assert_operator(deadline, :<=, start + 4)
  end

  private

  def connect_fake_clients
    with_stubbed_constructor(Vitaledge::V1::DdlService::Stub, @fake_ddl) do
      with_stubbed_constructor(Vitaledge::V1::DmlService::Stub, @fake_dml) do
        @client.connect('localhost', 7443, 'tenant_a')
      end
    end
  end

  def with_stubbed_constructor(klass, replacement)
    original = klass.method(:new)

    klass.define_singleton_method(:new) do |*args, **kwargs|
      if replacement.respond_to?(:call)
        replacement.call(*args, **kwargs)
      else
        replacement
      end
    end

    yield
  ensure
    klass.define_singleton_method(:new) do |*args, **kwargs, &block|
      original.call(*args, **kwargs, &block)
    end
  end
end
