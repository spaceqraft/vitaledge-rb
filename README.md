# vitaledge-rb

Ruby client library for VitalEdge, a graph database with a Cypher-compatible query interface over gRPC.

## Requirements

- Ruby 3.x
- Bundler
- A running VitalEdge server (default: localhost:7443)

## Installation

```bash
bundle install
```

## Quick Start

```ruby
require 'json'
require_relative 'lib/vitaledge'

client = VitalEdge.new.connect('localhost', 7443, 'default')

caps = client.get_capabilities
puts caps[:protocol_version]

result = client.execute('MATCH (n) RETURN n LIMIT 5')
puts result[:columns].inspect
result[:rows].each { |row| p row }

plan = client.explain('MATCH (n)-[r]->(m) RETURN n, r, m LIMIT 10')
puts JSON.pretty_generate(JSON.parse(plan[:explain_json]))
```

See examples/basic_usage.rb for a runnable version.

## Examples

### Basic Usage

```bash
ruby examples/basic_usage.rb
```

### Intermediate: Movie Recommendations

Dataset:
- https://www.kaggle.com/datasets/parasharmanas/movie-recommendation-system
- Required files: movies.csv and ratings.csv

Run:

```bash
ruby examples/intermediate_movie_recommendation.rb \
    --movies /path/to/movies.csv \
    --ratings /path/to/ratings.csv \
    --host localhost --port 7443 --tenant movierec
```

Useful options:
- --ratings-limit caps loaded ratings (0 means all rows)
- --user-sample controls how many active users get recommendations
- --batch-size controls ingest write size
- --limit controls top-N output tables

### Advanced: Cyber Threat Detection

Dataset:
- https://www.kaggle.com/datasets/hussainsheikh03/cyber-threat-detection

Run:

```bash
ruby examples/advanced_cyber_threat_detection.rb \
    --csv /path/to/cyberfeddefender_dataset.csv \
    --host localhost --port 7443 --tenant cyberthreat
```

Useful options:
- --threshold adjusts sensitivity for detected_malicious classification
- --batch-size controls ingest write size
- --limit controls rows printed per report section

## API

### Class

VitalEdge is the primary client class:

```ruby
client = VitalEdge.new.connect(host, port, tenant)
```

### Methods

#### connect(host, port, tenant = nil, timeout: nil)

Initializes DDL and DML gRPC stubs and stores tenant metadata.

#### get_capabilities(timeout: nil) -> Hash

Returns a hash containing server capabilities, including:
- protocol_version
- parser_versions
- ir_versions
- prepared_query_supported
- parameter_binding
- index_ddl_supported
- strict_variant_dispatch_supported
- max_write_batch_bytes fields

#### execute(query, params = nil, options = nil, timeout: nil) -> Hash

Runs a Cypher query and returns:
- columns: Array<String>
- rows: Array<Array>
- stats: Hash
- warnings: Array<Hash>

Supported execute options (snake_case and camelCase accepted):
- read_only / readOnly
- include_stats / includeStats
- include_warnings / includeWarnings
- allow_fallback_to_cypher / allowFallbackToCypher
- strict_variant_dispatch / strictVariantDispatch

#### explain(query, timeout: nil) -> Hash

Returns:
- explain_json (bytes)
- stats
- warnings

#### create_vertex_property_index(schema:, property:, if_not_exists: false, timeout: nil) -> Hash

Returns:
- created
- indexed_entities

#### create_edge_property_index(schema:, property:, if_not_exists: false, timeout: nil) -> Hash

Returns:
- created
- indexed_entities

## Parameterized Query Example

```ruby
require_relative 'lib/vitaledge'

client = VitalEdge.new.connect('localhost', 7443, 'default')

query = <<~CYPHER
    MATCH (:Movie {title: $movieTitle})<-[r:ACTED_IN]-(p:Person)
    WHERE r.role CONTAINS $actorRole
    RETURN p.name AS actor, r.role AS role
CYPHER

result = client.execute(
    query,
    {
        movieTitle: 'Wall Street',
        actorRole: 'Fox'
    },
    { include_stats: true }
)

columns = result[:columns]
result[:rows].map { |row| Hash[columns.zip(row)] }.each do |row|
    puts "#{row['actor']} #{row['role']}"
end
```

## Regenerating Proto Stubs

If VitalEdge proto definitions change, regenerate Ruby stubs:

```bash
bash scripts/gen_proto.sh
```

This uses grpc_tools_ruby_protoc and writes generated files into lib.

## Development

```bash
bundle install
ruby -c lib/vitaledge.rb
ruby -c examples/basic_usage.rb
ruby -c examples/intermediate_movie_recommendation.rb
ruby -c examples/advanced_cyber_threat_detection.rb
ruby test/vitaledge_test.rb
```
