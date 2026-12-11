#!/usr/bin/env ruby

require 'pg'
require 'time'
require 'uri'
require 'redis'
require 'json'
require 'net/http'
require 'base64'

require './utils'

if File.exist?('env.rb')
  #Default environment variables
  require './env'
end

$stdout.sync = true

def get_pending_portal_sessions(conn)
  sql = <<~SQL
    SELECT portal_session_id, org_id, portal_page_code, user_name
    FROM "PortalSessions"
    WHERE status = 'Pending'
      AND expired_date IS NOT NULL
      AND expired_date < NOW()
    ORDER BY expired_date ASC
  SQL

  conn.exec(sql)
end

def get_api_key(conn)
  #TODO : ใช้ tag ในการดึง api_key แทนการใช้ key_name
  sql = <<~SQL
    SELECT api_key
    FROM "ApiKeys"
    WHERE key_name = 'session-cleanup'
      AND key_status = 'Active'
  SQL

  result = conn.exec(sql)
  result.first&.fetch('api_key', nil)
end

def submit_portal_session_reject_api(row, apiKey, apiBaseUrl)
  portalSessionId = row['portal_session_id']

  apiUrl = "admin-api/AdminPortalSession/org/global/action/RejectExpiredPendingPortalSessionById/#{portalSessionId}"

  headers = {
    "X-Forward-Mutual-Key" => ENV["MUTUAL_KEY"],
  }

  make_request2(:post, apiUrl, {}, apiBaseUrl, apiKey, headers)
end

environment = ENV['ENVIRONMENT']
redisHost = ENV['REDIS_HOST']
redisPort = ENV['REDIS_PORT']

apiBaseUrl = ENV['API_BASE_URL']
mutualKey = ENV['MUTUAL_KEY']

puts("INFO : ### Start portal session cleanup jobs.")
puts("INFO : ### ENVIRONMENT=[#{environment}]")
puts("INFO : ### REDIS_HOST=[#{redisHost}]")
puts("INFO : ### REDIS_PORT=[#{redisPort}]")
puts("INFO : ### API_BASE_URL=[#{apiBaseUrl}]")
puts("INFO : ### MUTUAL_KEY=[#{mutualKey}]")

pgHost = ENV["PG_HOST"]
pgDb = ENV["PG_DB"]
conn = connect_db(pgHost, pgDb, ENV["PG_USER"], ENV["PG_PASSWORD"])
if (conn.nil?)
  puts("ERROR : ### Unable to connect to PostgreSQL --> Host=[#{pgHost}], DB=[#{pgDb}] !!!")
  exit 101
end
puts("INFO : ### Connected to PostgreSQL [#{pgHost}] [#{pgDb}]")

redis = Redis.new(host: redisHost, port: redisPort)

apiKey = get_api_key(conn)
if apiKey.nil?
  puts("ERROR : ### API key name [session-cleanup] with status [Active] not found!!!")
  exit 102
end

pendingSessionRows = get_pending_portal_sessions(conn)
pendingSessionRows.each do |row|
  portalSessionId = row['portal_session_id']
  orgId = row['org_id']
  portalPageCode = row['portal_page_code']

  puts("INFO : ### Found expired pending portal session: org_id=[#{orgId}], portal_session_id=[#{portalSessionId}], portal_page_code=[#{portalPageCode}]")
  submit_portal_session_reject_api(row, apiKey, apiBaseUrl)
end
