#!/usr/bin/env ruby
# frozen_string_literal: true

require 'csv'
require 'optparse'
require 'time'
require_relative '../lib/vitaledge'

MovieRecord = Struct.new(:movie_id, :title, :year, :genres, keyword_init: true)
RatingRecord = Struct.new(:user_id, :movie_id, :rating, :ts, keyword_init: true)

def parse_args
  options = {
    host: 'localhost',
    port: 7443,
    tenant: 'movierec',
    batch_size: 1000,
    ratings_limit: 10_000,
    user_sample: 50,
    limit: 10
  }

  parser = OptionParser.new do |opts|
    opts.banner = 'Usage: ruby examples/intermediate_movie_recommendation.rb --movies movies.csv --ratings ratings.csv [options]'

    opts.on('--movies PATH', 'Path to movies.csv') { |v| options[:movies] = v }
    opts.on('--ratings PATH', 'Path to ratings.csv') { |v| options[:ratings] = v }
    opts.on('--host HOST', 'VitalEdge host (default: localhost)') { |v| options[:host] = v }
    opts.on('--port PORT', Integer, 'VitalEdge gRPC port (default: 7443)') { |v| options[:port] = v }
    opts.on('--tenant TENANT', 'VitalEdge tenant (default: movierec)') { |v| options[:tenant] = v }
    opts.on('--batch-size N', Integer, 'Ingest batch size (default: 1000)') { |v| options[:batch_size] = v }
    opts.on('--ratings-limit N', Integer, 'Cap ratings rows loaded, 0 for all (default: 10000)') { |v| options[:ratings_limit] = v }
    opts.on('--user-sample N', Integer, 'Top active users to recommend for (default: 50)') { |v| options[:user_sample] = v }
    opts.on('--limit N', Integer, 'Top-N output rows (default: 10)') { |v| options[:limit] = v }
  end

  parser.parse!

  if options[:movies].nil? || options[:ratings].nil?
    warn parser.to_s
    exit 1
  end

  options
end

def parse_title_year(raw_title)
  title = raw_title.to_s.strip
  match = title.match(/\((\d{4})\)\s*$/)
  return [title, 0] unless match

  [title[0...match.begin(0)].strip, match[1].to_i]
end

def load_movies(path)
  movies = []

  CSV.foreach(path, headers: true) do |row|
    movie_id = (row['movieId'] || row['movie_id']).to_i
    next if movie_id.zero?

    title, year = parse_title_year(row['title'])
    genres = (row['genres'] || '').split('|').map(&:strip).reject { |g| g.empty? || g.casecmp('(no genres listed)').zero? }
    movies << MovieRecord.new(movie_id: movie_id, title: title, year: year, genres: genres)
  end

  movies
end

def load_ratings(path, limit)
  ratings = []

  CSV.foreach(path, headers: true) do |row|
    user_id = (row['userId'] || row['user_id']).to_i
    movie_id = (row['movieId'] || row['movie_id']).to_i
    next if user_id.zero? || movie_id.zero?

    ratings << RatingRecord.new(
      user_id: user_id,
      movie_id: movie_id,
      rating: row['rating'].to_f,
      ts: (row['timestamp'] || row['ts']).to_i
    )

    break if limit.positive? && ratings.size >= limit
  end

  ratings
end

def each_slice(items, size)
  return enum_for(:each_slice, items, size) unless block_given?

  i = 0
  while i < items.length
    yield items[i, size]
    i += size
  end
end

def rows_as_hashes(result)
  columns = result[:columns] || []
  (result[:rows] || []).map { |row| Hash[columns.zip(row)] }
end

def print_rows(title, rows)
  puts
  puts "=== #{title} ==="
  if rows.empty?
    puts '  (no results)'
    return
  end
  rows.each { |row| puts "  #{row}" }
end

def reset_graph(client)
  client.execute('MATCH (n:Movie|Genre|User) DETACH DELETE n')
end

def ensure_ingest_indexes(client)
  specs = [
    [:vertex_id, 'Movie', 'movie_id'],
    [:vertex_id, 'User', 'user_id'],
    [:vertex_id, 'Genre', 'genre']
  ]

  specs.each do |kind, schema, property|
    response =
      if kind == :vertex_id
        client.create_vertex_id(schema: schema, properties: [property], if_not_exists: true)
      elsif kind == :edge_id
        client.create_edge_id(schema: schema, properties: [property], if_not_exists: true)
      elsif kind == :vertex_index
        client.create_vertex_property_index(schema: schema, property: property, if_not_exists: true)
      else
        client.create_edge_property_index(schema: schema, property: property, if_not_exists: true)
      end

    state = response[:created] ? 'created' : 'already exists'
    puts "Index #{schema}.#{property}: #{state}"
  rescue GRPC::BadStatus => e
    puts "Index #{schema}.#{property}: failed (#{e.class}: #{e.message})"
  end
end

def ingest_graph(client, movies, ratings, batch_size)
  movie_query = <<~CYPHER
    UNWIND $movies AS m
    CREATE (:Movie {movie_id: m.movie_id, title: m.title, year: m.year})
  CYPHER

  genre_query = <<~CYPHER
    UNWIND $genres AS g
    CREATE (:Genre {genre: g.genre})
  CYPHER

  genred_query = <<~CYPHER
    UNWIND $pairs AS p
    MATCH (m:Movie {movie_id: p.movie_id})
    MATCH (g:Genre {genre: p.genre})
    CREATE (m)-[:GENRED]->(g)
  CYPHER

  user_query = <<~CYPHER
    UNWIND $users AS u
    CREATE (:User {user_id: u.user_id})
  CYPHER

  rating_query = <<~CYPHER
    UNWIND $ratings AS r
    MATCH (u:User {user_id: r.user_id})
    MATCH (m:Movie {movie_id: r.movie_id})
    CREATE (u)-[:RATED {rating: r.rating, ts: r.ts}]->(m)
  CYPHER

  unique_genres = movies.flat_map(&:genres).uniq.sort
  puts "Pass 1: genre vertices (#{unique_genres.length} rows)"
  each_slice(unique_genres, batch_size).with_index(1) do |batch, i|
    client.execute(genre_query, { genres: batch.map { |genre| { genre: genre } } })
    puts "  batch #{i} rows=#{batch.length}"
  end

  puts "Pass 2a: movie vertices (#{movies.length} rows)"
  each_slice(movies, batch_size).with_index(1) do |batch, i|
    payload = batch.map { |m| { movie_id: m.movie_id, title: m.title, year: m.year } }
    client.execute(movie_query, { movies: payload })
    puts "  batch #{i} rows=#{batch.length}"
  end

  pairs = movies.flat_map { |m| m.genres.map { |g| { movie_id: m.movie_id, genre: g } } }
  puts "Pass 2b: GENRED edges (#{pairs.length} rows)"
  each_slice(pairs, batch_size).with_index(1) do |batch, i|
    client.execute(genred_query, { pairs: batch })
    puts "  batch #{i} rows=#{batch.length}"
  end

  unique_users = ratings.map(&:user_id).uniq.sort
  puts "Pass 3a: user vertices (#{unique_users.length} rows)"
  each_slice(unique_users, batch_size).with_index(1) do |batch, i|
    client.execute(user_query, { users: batch.map { |u| { user_id: u } } })
    puts "  batch #{i} rows=#{batch.length}"
  end

  puts "Pass 3b: ratings (#{ratings.length} rows)"
  each_slice(ratings, batch_size).with_index(1) do |batch, i|
    payload = batch.map { |r| { user_id: r.user_id, movie_id: r.movie_id, rating: r.rating, ts: r.ts } }
    client.execute(rating_query, { ratings: payload })
    puts "  batch #{i} rows=#{batch.length}"
  end
end

def score_movies(client, ratings, batch_size)
  sum_by_movie = Hash.new(0.0)
  count_by_movie = Hash.new(0)
  total_sum = 0.0
  total_count = 0

  ratings.each do |r|
    sum_by_movie[r.movie_id] += r.rating
    count_by_movie[r.movie_id] += 1
    total_sum += r.rating
    total_count += 1
  end

  global_avg = total_count.zero? ? 3.0 : (total_sum / total_count)
  c = 25.0
  updates = count_by_movie.map do |movie_id, num_ratings|
    avg_rating = sum_by_movie[movie_id] / num_ratings
    base_score = (c * global_avg + avg_rating * num_ratings) / (c + num_ratings)
    {
      movie_id: movie_id,
      avg_rating: avg_rating,
      num_ratings: num_ratings,
      base_score: base_score
    }
  end

  query = <<~CYPHER
    UNWIND $updates AS u
    MATCH (m:Movie {movie_id: u.movie_id})
    SET m.avg_rating = u.avg_rating,
        m.num_ratings = u.num_ratings,
        m.base_score = u.base_score
  CYPHER

  puts "Scoring movie stats (#{updates.length} rows)"
  each_slice(updates, batch_size).with_index(1) do |batch, i|
    client.execute(query, { updates: batch })
    puts "  batch #{i} rows=#{batch.length}"
  end
end

def decade_affinity(client, user_id)
  query = <<~CYPHER
    MATCH (u:User {user_id: $user_id})-[r:RATED]->(m:Movie)
    WHERE m.year > 0
    RETURN m.year AS year, avg(r.rating) AS avg_rating
  CYPHER

  rows = rows_as_hashes(client.execute(query, { user_id: user_id }))
  sums = Hash.new(0.0)
  counts = Hash.new(0)

  rows.each do |row|
    year = row['year'].to_i
    next if year <= 0

    decade = (year / 10) * 10
    sums[decade] += row['avg_rating'].to_f
    counts[decade] += 1
  end

  affinity = {}
  sums.each_key { |decade| affinity[decade] = sums[decade] / counts[decade] }
  affinity
end

def collaborative_candidates(client, user_id, limit)
  query = <<~CYPHER
    MATCH (target:User {user_id: $user_id})-[r1:RATED]->(shared:Movie)<-[r2:RATED]-(peer:User)
    WHERE peer <> target AND abs(r1.rating - r2.rating) <= 1.5
    WITH target, peer, count(shared) AS shared_count, avg(abs(r1.rating - r2.rating)) AS avg_diff
    WHERE shared_count >= 3
    WITH target, peer, shared_count * (1.0 / (1.0 + avg_diff)) AS similarity
    ORDER BY similarity DESC
    LIMIT 30
    MATCH (peer)-[rp:RATED]->(candidate:Movie)
    WHERE rp.rating >= 4.0 AND NOT (target)-[:RATED]->(candidate)
    RETURN candidate.movie_id AS movie_id,
           candidate.title AS title,
           candidate.year AS year,
           coalesce(candidate.base_score, 0.0) AS base_score,
           avg(rp.rating) AS peer_avg,
           count(rp) AS peer_count,
           sum(similarity) AS total_sim
    ORDER BY total_sim DESC
    LIMIT $candidate_limit
  CYPHER

  rows_as_hashes(client.execute(query, { user_id: user_id, candidate_limit: limit }))
end

def write_recommendations(client, user_id, recommendations)
  return if recommendations.empty?

  payload = recommendations.each_with_index.map do |rec, idx|
    { user_id: user_id, movie_id: rec[:movie_id], score: rec[:score], rank: idx + 1 }
  end

  query = <<~CYPHER
    UNWIND $recs AS r
    MATCH (u:User {user_id: r.user_id}), (m:Movie {movie_id: r.movie_id})
    CREATE (u)-[rec:RECOMMENDED]->(m)
    SET rec.score = r.score, rec.rank = r.rank
  CYPHER

  client.execute(query, { recs: payload })
end

def recommend_for_users(client, user_sample, limit)
  users_query = <<~CYPHER
    MATCH (u:User)-[:RATED]->()
    RETURN u.user_id AS user_id, count(*) AS rated_count
    ORDER BY rated_count DESC
    LIMIT $n
  CYPHER

  users = rows_as_hashes(client.execute(users_query, { n: user_sample }))

  users.each_with_index do |user, idx|
    user_id = user['user_id'].to_i
    puts "User #{idx + 1}/#{users.length} user_id=#{user_id}: scoring candidates"

    affinity = decade_affinity(client, user_id)
    candidates = collaborative_candidates(client, user_id, limit * 4)

    scored = candidates.map do |c|
      year = c['year'].to_i
      decade = year.positive? ? ((year / 10) * 10) : 0
      collab = c['peer_avg'].to_f * Math.log(1.0 + c['peer_count'].to_f) * c['total_sim'].to_f
      decade_boost = decade.zero? ? 0.0 : affinity.fetch(decade, 0.0) * 0.5
      base_boost = c['base_score'].to_f * 0.3
      {
        movie_id: c['movie_id'].to_i,
        title: c['title'].to_s,
        year: year,
        score: (collab + decade_boost + base_boost).round(4)
      }
    end

    top = scored.sort_by { |r| -r[:score] }.first(limit)
    write_recommendations(client, user_id, top)
  end
end

def print_top_overall(client, limit)
  query = <<~CYPHER
    MATCH (m:Movie)
    WHERE m.num_ratings >= 1
    RETURN m.title AS title, m.year AS year, m.avg_rating AS avg_rating,
           m.num_ratings AS num_ratings, m.base_score AS score
    ORDER BY score DESC
    LIMIT $limit
  CYPHER

  rows = rows_as_hashes(client.execute(query, { limit: limit }))
  print_rows("Top #{limit} Overall Movies (Bayesian score)", rows)
end

def print_top_per_genre(client, limit)
  genres = rows_as_hashes(client.execute('MATCH (g:Genre) RETURN g.genre AS genre ORDER BY g.genre')).map { |r| r['genre'] }.compact

  query = <<~CYPHER
    MATCH (m:Movie)-[:GENRED]->(g:Genre {genre: $genre})
    WHERE m.num_ratings >= 1
    RETURN m.title AS title, m.year AS year, m.base_score AS score
    ORDER BY score DESC
    LIMIT $limit
  CYPHER

  genres.each do |genre|
    rows = rows_as_hashes(client.execute(query, { genre: genre, limit: limit }))
    print_rows("Top #{limit} #{genre} Movies", rows)
  end
end

def print_top_recent_year(client, limit)
  max_year_rows = rows_as_hashes(client.execute('MATCH (m:Movie) WHERE m.year > 0 AND m.num_ratings >= 1 RETURN max(m.year) AS max_year'))
  max_year = max_year_rows.dig(0, 'max_year').to_i

  if max_year.zero?
    puts
    puts '=== Top Recent Year Movies ==='
    puts '  (no year data available)'
    return
  end

  query = <<~CYPHER
    MATCH (m:Movie)
    WHERE m.year = $year AND m.num_ratings >= 1
    RETURN m.title AS title, m.year AS year, m.avg_rating AS avg_rating, m.base_score AS score
    ORDER BY score DESC
    LIMIT $limit
  CYPHER

  rows = rows_as_hashes(client.execute(query, { year: max_year, limit: limit }))
  print_rows("Top #{limit} Movies from #{max_year}", rows)
end

def print_user_recommendations(client, limit, display_count = 5)
  users_query = <<~CYPHER
    MATCH (u:User)-[rec:RECOMMENDED]->()
    RETURN u.user_id AS user_id, count(rec) AS rec_count
    ORDER BY rec_count DESC
    LIMIT $n
  CYPHER

  users = rows_as_hashes(client.execute(users_query, { n: display_count }))

  rec_query = <<~CYPHER
    MATCH (u:User {user_id: $user_id})-[rec:RECOMMENDED]->(m:Movie)
    RETURN m.title AS title, m.year AS year, rec.score AS score, rec.rank AS rank
    ORDER BY rank
    LIMIT $limit
  CYPHER

  users.each do |row|
    user_id = row['user_id'].to_i
    recs = rows_as_hashes(client.execute(rec_query, { user_id: user_id, limit: limit }))
    print_rows("Top #{limit} Recommendations for User #{user_id}", recs)
  end
end

def main
  args = parse_args

  puts "Loading movies from #{args[:movies]} ..."
  movies = load_movies(args[:movies])
  puts "  #{movies.length} movies loaded"

  puts "Loading ratings from #{args[:ratings]} ..."
  ratings = load_ratings(args[:ratings], args[:ratings_limit])
  puts "  #{ratings.length} ratings loaded"

  if movies.empty? || ratings.empty?
    warn 'No data found. Check CSV paths and columns.'
    exit 1
  end

  client = VitalEdge.new.connect(args[:host], args[:port], args[:tenant])

  caps = client.get_capabilities
  puts "Protocol version: #{caps[:protocol_version]}"

  puts 'Resetting graph...'
  reset_graph(client)

  puts 'Ensuring ingest indexes...'
  ensure_ingest_indexes(client)

  puts 'Ingesting graph...'
  ingest_graph(client, movies, ratings, args[:batch_size])

  puts 'Scoring movies...'
  score_movies(client, ratings, args[:batch_size])

  puts "Generating recommendations for top #{args[:user_sample]} active users..."
  recommend_for_users(client, args[:user_sample], args[:limit])

  puts
  puts 'Results:'
  print_top_overall(client, args[:limit])
  print_top_per_genre(client, args[:limit])
  print_top_recent_year(client, args[:limit])
  print_user_recommendations(client, args[:limit])
end

main if __FILE__ == $PROGRAM_NAME
