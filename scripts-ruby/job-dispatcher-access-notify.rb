#!/usr/bin/env ruby

require 'pg'
require 'time'
require 'uri'
require 'redis'
require 'net/http'
require 'json'
require 'securerandom'

require './utils'

if File.exist?('env.rb')
  #Default environment variables
  require './env'
end

def get_noti_channels(conn, orgId)
  sql = "SELECT * FROM \"NotiChannels\" WHERE (org_id = $1) AND (status = $2)"

  res = conn.exec_params(sql, [orgId, 'Enabled'])
  res.to_a
end

def channel_matches_event?(channel, eventType)
  matched = channel['events_matched']
  return false if matched.nil? || matched.empty?

  matched.split('|').include?(eventType)
end

def build_discord_embed(eventType, hash)
  now = Time.now.strftime('%Y-%m-%d %H:%M:%S')

  case eventType
  when 'Backup.Done'
    filename   = hash['FILENAME']   || '-'
    bucket     = hash['BUCKET']     || '-'
    path       = hash['PATH']       || '-'
    schedule   = hash['SCHEDULE']   || '-'
    error      = hash['ERROR']      || '-'
    file_size  = hash['FILE_SIZE']  || nil
    duration   = hash['DURATION']   || nil
    start_time = hash['START_TIME'] || nil
    end_time   = hash['END_TIME']   || nil

    success_flag = hash['SUCCESS']
    is_success = success_flag.nil? || success_flag == 'true'
    if is_success
      lines = [
        "**สถานะ**: ✅ Success",
        "**ไฟล์**: #{filename}",
        "**Bucket**: #{bucket}",
        "**Path**: #{path}",
        "**Schedule**: #{schedule}",
      ]
      lines << "**File Size**: #{file_size}" if file_size
      lines << "**Duration**: #{duration}"   if duration
      lines << "**Start**: #{start_time}"    if start_time
      lines << "**End**: #{end_time}"        if end_time
      lines << "**เวลา**: #{now}"
      { title: 'Backup Done', color: 0x57F287, description: lines.join("\n") }
    else
      lines = [
        "**สถานะ**: ❌ Failed",
        "**Error**: #{error}",
        "**Schedule**: #{schedule}",
      ]
      lines << "**Duration**: #{duration}" if duration
      lines << "**เวลา**: #{now}"
      { title: 'Backup Done', color: 0xED4245, description: lines.join("\n") }
    end

  when 'Restore.Success'
    filename   = hash['FILENAME']   || '-'
    duration   = hash['DURATION']   || nil
    start_time = hash['START_TIME'] || nil
    end_time   = hash['END_TIME']   || nil

    lines = [
      "**สถานะ**: ✅ Success",
      "**ไฟล์**: #{filename}",
    ]
    lines << "**Duration**: #{duration}"   if duration
    lines << "**Start**: #{start_time}"    if start_time
    lines << "**End**: #{end_time}"        if end_time
    lines << "**เวลา**: #{now}"
    { title: 'Restore Done', color: 0x57F287, description: lines.join("\n") }

  when 'Restore.Failed'
    filename = hash['FILENAME'] || '-'
    error    = hash['ERROR']    || '-'
    duration = hash['DURATION'] || nil

    lines = [
      "**สถานะ**: ❌ Failed",
      "**ไฟล์**: #{filename}",
      "**Error**: #{error}",
    ]
    lines << "**Duration**: #{duration}" if duration
    lines << "**เวลา**: #{now}"
    { title: 'Restore Done', color: 0xED4245, description: lines.join("\n") }

  when 'SupportCase.Trigger'
    action = hash['ACTION'] || '-'
    actionTitle = { 'create' => 'Created', 'status-change' => 'Status Changed', 'comment' => 'Commented' }[action] || action
    subject = hash['SUBJECT'].to_s.empty? ? '-' : hash['SUBJECT']
    caseRef = hash['CASE_REF'].to_s.empty? ? '-' : hash['CASE_REF']
    status = hash['STATUS'].to_s.empty? ? '-' : hash['STATUS']
    priority = hash['PRIORITY'].to_s.empty? ? nil : hash['PRIORITY']
    merchantOrgId = hash['MERCHANT_ORG_ID'].to_s.empty? ? '-' : hash['MERCHANT_ORG_ID']
    actionBy = hash['ACTION_BY'].to_s.empty? ? '-' : hash['ACTION_BY']

    {
      title: "Support Case #{actionTitle}",
      color: 0x5865F2,
      description: [
        "**เรื่อง**: #{subject}",
        "**Ref**: #{caseRef}",
        "**สถานะ**: #{status}",
        priority ? "**ความสำคัญ**: #{priority}" : nil,
        "**Org**: #{merchantOrgId}",
        "**โดย**: #{actionBy}",
        "**เวลา**: #{now}",
      ].compact.join("\n")
    }

  when 'PortalSession.Rejected'
    portalSessionId = hash['PORTAL_SESSION_ID'].to_s.empty? ? '-' : hash['PORTAL_SESSION_ID']
    portalPageCode = hash['PORTAL_PAGE_CODE'].to_s.empty? ? '-' : hash['PORTAL_PAGE_CODE']
    userName = hash['USER_NAME'].to_s.empty? ? '-' : hash['USER_NAME']
    orgId = hash['ORG_ID'].to_s.empty? ? '-' : hash['ORG_ID']
    statusReason = hash['STATUS_REASON'].to_s.empty? ? '-' : hash['STATUS_REASON']

    {
      title: 'Portal Session Rejected (Expired)',
      color: 0xED4245,
      description: [
        "**Session ID**: #{portalSessionId}",
        "**Portal Page**: #{portalPageCode}",
        "**ผู้ใช้**: #{userName}",
        "**Org**: #{orgId}",
        "**เหตุผล**: #{statusReason}",
        "**เวลา**: #{now}",
      ].join("\n")
    }

  when 'TenantRegistration.Event'
    action = hash['ACTION'] || '-'
    actionTitle = { 'create' => 'Created', 'update' => 'Updated', 'approve' => 'Approved', 'reject' => 'Rejected' }[action] || action
    requestId = hash['REQUEST_ID'].to_s.empty? ? '-' : hash['REQUEST_ID']
    email = hash['EMAIL'].to_s.empty? ? '-' : hash['EMAIL']
    name = [hash['FIRST_NAME'], hash['LAST_NAME']].compact.reject(&:empty?).join(' ')
    name = '-' if name.empty?
    tenantCode = hash['TENANT_CODE'].to_s.empty? ? '-' : hash['TENANT_CODE']
    status = hash['SR_STATUS'].to_s.empty? ? '-' : hash['SR_STATUS']
    reason = hash['REASON'].to_s.empty? ? nil : hash['REASON']
    color = { 'approve' => 0x57F287, 'reject' => 0xED4245 }[action] || 0x5865F2

    {
      title: "Tenant Registration #{actionTitle}",
      color: color,
      description: [
        "**Ref**: #{requestId}",
        "**ชื่อ**: #{name}",
        "**อีเมล**: #{email}",
        "**Tenant Code**: #{tenantCode}",
        "**สถานะ**: #{status}",
        reason ? "**เหตุผล**: #{reason}" : nil,
        "**เวลา**: #{now}",
      ].compact.join("\n")
    }

  else
    { title: eventType.to_s, color: 0x99AAB5, description: '' }
  end
end

def build_message(eventType, hash, bold)
  now = Time.now.strftime('%Y-%m-%d %H:%M:%S')

  case eventType
  when 'Backup.Done'
    filename   = hash['FILENAME']   || '-'
    bucket     = hash['BUCKET']     || '-'
    path       = hash['PATH']       || '-'
    schedule   = hash['SCHEDULE']   || '-'
    error      = hash['ERROR']      || '-'
    file_size  = hash['FILE_SIZE']  || nil
    duration   = hash['DURATION']   || nil
    start_time = hash['START_TIME'] || nil
    end_time   = hash['END_TIME']   || nil

    success_flag = hash['SUCCESS']
    is_success = success_flag.nil? || success_flag == 'true'
    if is_success
      lines = [
        bold.call('Backup Done'),
        "#{bold.call('สถานะ')}: ✅ Success",
        "#{bold.call('ไฟล์')}: #{filename}",
        "#{bold.call('Bucket')}: #{bucket}",
        "#{bold.call('Path')}: #{path}",
        "#{bold.call('Schedule')}: #{schedule}",
      ]
      lines << "#{bold.call('File Size')}: #{file_size}" if file_size
      lines << "#{bold.call('Duration')}: #{duration}"   if duration
      lines << "#{bold.call('Start')}: #{start_time}"    if start_time
      lines << "#{bold.call('End')}: #{end_time}"        if end_time
      lines << "#{bold.call('เวลา')}: #{now}"
      lines.join("\n")
    else
      lines = [
        bold.call('Backup Done'),
        "#{bold.call('สถานะ')}: ❌ Failed",
        "#{bold.call('Error')}: #{error}",
        "#{bold.call('Schedule')}: #{schedule}",
      ]
      lines << "#{bold.call('Duration')}: #{duration}" if duration
      lines << "#{bold.call('เวลา')}: #{now}"
      lines.join("\n")
    end

  when 'Restore.Success'
    filename   = hash['FILENAME']   || '-'
    duration   = hash['DURATION']   || nil
    start_time = hash['START_TIME'] || nil
    end_time   = hash['END_TIME']   || nil

    lines = [
      bold.call('Restore Done'),
      "#{bold.call('สถานะ')}: ✅ Success",
      "#{bold.call('ไฟล์')}: #{filename}",
    ]
    lines << "#{bold.call('Duration')}: #{duration}" if duration
    lines << "#{bold.call('Start')}: #{start_time}"  if start_time
    lines << "#{bold.call('End')}: #{end_time}"      if end_time
    lines << "#{bold.call('เวลา')}: #{now}"
    lines.join("\n")

  when 'Restore.Failed'
    filename = hash['FILENAME'] || '-'
    error    = hash['ERROR']    || '-'
    duration = hash['DURATION'] || nil

    lines = [
      bold.call('Restore Done'),
      "#{bold.call('สถานะ')}: ❌ Failed",
      "#{bold.call('ไฟล์')}: #{filename}",
      "#{bold.call('Error')}: #{error}",
    ]
    lines << "#{bold.call('Duration')}: #{duration}" if duration
    lines << "#{bold.call('เวลา')}: #{now}"
    lines.join("\n")

  when 'SupportCase.Trigger'
    action = hash['ACTION'] || '-'
    actionTitle = { 'create' => 'Created', 'status-change' => 'Status Changed', 'comment' => 'Commented' }[action] || action
    subject = hash['SUBJECT'].to_s.empty? ? '-' : hash['SUBJECT']
    caseRef = hash['CASE_REF'].to_s.empty? ? '-' : hash['CASE_REF']
    status = hash['STATUS'].to_s.empty? ? '-' : hash['STATUS']
    priority = hash['PRIORITY'].to_s.empty? ? nil : hash['PRIORITY']
    merchantOrgId = hash['MERCHANT_ORG_ID'].to_s.empty? ? '-' : hash['MERCHANT_ORG_ID']
    actionBy = hash['ACTION_BY'].to_s.empty? ? '-' : hash['ACTION_BY']

    [
      bold.call("Support Case #{actionTitle}"),
      "#{bold.call('เรื่อง')}: #{subject}",
      "#{bold.call('Ref')}: #{caseRef}",
      "#{bold.call('สถานะ')}: #{status}",
      priority ? "#{bold.call('ความสำคัญ')}: #{priority}" : nil,
      "#{bold.call('Org')}: #{merchantOrgId}",
      "#{bold.call('โดย')}: #{actionBy}",
      "#{bold.call('เวลา')}: #{now}",
    ].compact.join("\n")

  when 'PortalSession.Rejected'
    portalSessionId = hash['PORTAL_SESSION_ID'].to_s.empty? ? '-' : hash['PORTAL_SESSION_ID']
    portalPageCode = hash['PORTAL_PAGE_CODE'].to_s.empty? ? '-' : hash['PORTAL_PAGE_CODE']
    userName = hash['USER_NAME'].to_s.empty? ? '-' : hash['USER_NAME']
    orgId = hash['ORG_ID'].to_s.empty? ? '-' : hash['ORG_ID']
    statusReason = hash['STATUS_REASON'].to_s.empty? ? '-' : hash['STATUS_REASON']

    [
      bold.call('Portal Session Rejected (Expired)'),
      "#{bold.call('Session ID')}: #{portalSessionId}",
      "#{bold.call('Portal Page')}: #{portalPageCode}",
      "#{bold.call('ผู้ใช้')}: #{userName}",
      "#{bold.call('Org')}: #{orgId}",
      "#{bold.call('เหตุผล')}: #{statusReason}",
      "#{bold.call('เวลา')}: #{now}",
    ].join("\n")

  when 'TenantRegistration.Event'
    action = hash['ACTION'] || '-'
    actionTitle = { 'create' => 'Created', 'update' => 'Updated', 'approve' => 'Approved', 'reject' => 'Rejected' }[action] || action
    requestId = hash['REQUEST_ID'].to_s.empty? ? '-' : hash['REQUEST_ID']
    email = hash['EMAIL'].to_s.empty? ? '-' : hash['EMAIL']
    name = [hash['FIRST_NAME'], hash['LAST_NAME']].compact.reject(&:empty?).join(' ')
    name = '-' if name.empty?
    tenantCode = hash['TENANT_CODE'].to_s.empty? ? '-' : hash['TENANT_CODE']
    status = hash['SR_STATUS'].to_s.empty? ? '-' : hash['SR_STATUS']
    reason = hash['REASON'].to_s.empty? ? nil : hash['REASON']

    [
      bold.call("Tenant Registration #{actionTitle}"),
      "#{bold.call('Ref')}: #{requestId}",
      "#{bold.call('ชื่อ')}: #{name}",
      "#{bold.call('อีเมล')}: #{email}",
      "#{bold.call('Tenant Code')}: #{tenantCode}",
      "#{bold.call('สถานะ')}: #{status}",
      reason ? "#{bold.call('เหตุผล')}: #{reason}" : nil,
      "#{bold.call('เวลา')}: #{now}",
    ].compact.join("\n")

  else
    bold.call(eventType.to_s)
  end
end

def send_discord(webhookUrl, body, lines, jobId)
  begin
    uri = URI.parse(webhookUrl)

    unless ['http', 'https'].include?(uri.scheme)
      str = "INFO : [#{jobId}] : Discord notify failed: unsupported URL scheme '#{uri.scheme}'"
      lines << str
      puts(str)
      return nil
    end

    http = Net::HTTP.new(uri.host, uri.port)
    http.use_ssl = (uri.scheme == 'https')
    http.open_timeout = 5
    http.read_timeout = 5

    request = Net::HTTP::Post.new(uri)
    request['Content-Type'] = 'application/json'
    request.body = body.to_json

    response = http.request(request)

    str = "INFO : [#{jobId}] : Discord notify response: status=#{response.code}"
    lines << str
    puts(str)

    response
  rescue StandardError => ex
    str = "INFO : [#{jobId}] : Discord notify failed: #{ex.class} #{ex.message}"
    lines << str
    puts(str)
    nil
  end
end

def send_telegram(botToken, chatId, message, lines, jobId)
  begin
    if botToken.nil? || botToken.empty? || chatId.nil? || chatId.empty?
      str = "INFO : [#{jobId}] : Telegram notify failed: missing bot token or chat id"
      lines << str
      puts(str)
      return nil
    end

    uri = URI.parse("https://api.telegram.org/bot#{botToken}/sendMessage")

    http = Net::HTTP.new(uri.host, uri.port)
    http.use_ssl = true
    http.open_timeout = 5
    http.read_timeout = 5

    request = Net::HTTP::Post.new(uri)
    request['Content-Type'] = 'application/json'
    request.body = { chat_id: chatId, text: message, parse_mode: 'Markdown' }.to_json

    response = http.request(request)

    str = "INFO : [#{jobId}] : Telegram notify response: status=#{response.code}"
    lines << str
    puts(str)

    response
  rescue StandardError => ex
    str = "INFO : [#{jobId}] : Telegram notify failed: #{ex.class} #{ex.message}"
    lines << str
    puts(str)
    nil
  end
end

def notify_channel(channel, eventType, hash, lines, jobId)
  channelName = channel['channel_name']
  type = channel['type']

  case type
  when 'Discord'
    webhookUrl = channel['discord_webhook_url']
    if webhookUrl.nil? || webhookUrl.empty?
      str = "INFO : [#{jobId}] : Skip channel [#{channelName}] (Discord) : discord_webhook_url not configured"
      lines << str
      puts(str)
      return
    end

    embed = build_discord_embed(eventType, hash)
    str = "INFO : [#{jobId}] : Notifying Discord channel [#{channelName}]"
    lines << str
    puts(str)
    send_discord(webhookUrl, { embeds: [embed] }, lines, jobId)

  when 'Telegram'
    botToken = channel['telegram_webhook_url']
    chatId = channel['telegram_chat_id']

    message = build_message(eventType, hash, ->(s) { "*#{s}*" })
    str = "INFO : [#{jobId}] : Notifying Telegram channel [#{channelName}]"
    lines << str
    puts(str)
    send_telegram(botToken, chatId, message, lines, jobId)

  else
    str = "INFO : [#{jobId}] : Skip channel [#{channelName}] : unsupported type [#{type}]"
    lines << str
    puts(str)
  end
end

# SupportCase.Trigger and PortalSession.Rejected arrive via JobService#AddJob — the
# "Jobs" row already exists (status 'Pending', Id present) before this dispatcher
# ever sees it, same as every other AddJob-sourced event in
# job-dispatcher-payment-notify.rb, so we drive that same row's status straight
# through (Submitted -> Running -> Done) via job_message2.
def process_addjob_sourced_job(stream, data, conn)
  lines = []
  jobId = data['Id']
  eventType = data['Type']

  params = data['Parameters']
  hash = params.map { |p| [p['Name'], p['Value']] }.to_h
  orgId = 'global'

  str = "INFO : [#{jobId}] : Processing job from stream [#{stream}] for event [#{eventType}]"
  puts(str)
  lines.push(str)

  jobStatus = 'Submitted'
  update_job_status(conn, jobId, jobStatus)

  jobStatus = 'Running'
  update_job_status(conn, jobId, jobStatus)

  channels = get_noti_channels(conn, orgId)
  if channels.empty?
    str = "ERROR : [#{jobId}] : No enabled notification channel found for org [#{orgId}]"
    puts(str)
    lines.push(str)

    message = lines.join("\n")
    update_job_done2(conn, jobId, 0, 1, message)
    return
  end

  matchedCount = 0
  channels.each do |channel|
    next unless channel_matches_event?(channel, eventType)

    matchedCount += 1
    notify_channel(channel, eventType, hash, lines, jobId)
  end

  str = "INFO : [#{jobId}] : Done processing job from stream [#{stream}], matched [#{matchedCount}] channel(s) for event [#{eventType}]"
  puts(str)
  lines.push(str)

  message = lines.join("\n")
  update_job_done2(conn, jobId, 1, 0, message)
end

# Backup.Done/Restore.Success/Restore.Failed arrive via job-db-backup.rb's own
# redis.xadd (no "Id", just Type+Parameters — the backup job row is already
# Done/Failed by the time this fires), same shape job-dispatcher-generic-notify.rb
# already handles, so we keep its approach: a separate tracking "Jobs" row for the
# notification itself rather than re-touching the already-finished backup job row.
def create_noti_event_job(conn, eventType, hash)
  noti_job_id = SecureRandom.uuid
  now = Time.now.utc
  filename = hash['FILENAME'] || '-'
  bucket   = hash['BUCKET']   || '-'
  path     = hash['PATH']     || '-'
  schedule = hash['SCHEDULE'] || '-'
  error    = hash['ERROR']    || '-'

  description = case eventType
    when 'Backup.Done'
      "Backup completed: #{bucket}/#{path}/#{filename} (#{schedule})"
    when 'Restore.Success'
      "Restore completed: #{filename}"
    when 'Restore.Failed'
      "Restore failed: #{error}"
    else
      eventType
    end

  params_json = hash.map { |k, v| { 'Name' => k, 'Value' => v.to_s } }.to_json

  status = eventType.end_with?('.Done') || eventType.end_with?('.Success') ? 'Done' : 'Failed'
  sql = <<~SQL
    INSERT INTO "Jobs"
      (job_id, org_id, status, name, description, type, tags, configuration, progress_pct, succeed_cnt, failed_cnt, created_date, updated_date, end_date)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 100, $9, $10, $11, $11, $11)
  SQL
  succeed_cnt = status == 'Done' ? 1 : 0
  failed_cnt  = status == 'Done' ? 0 : 1
  conn.exec_params(sql, [noti_job_id, 'global', status, eventType, description, eventType, 'notify', params_json, succeed_cnt, failed_cnt, now])
  noti_job_id
rescue => e
  puts "WARN : create_noti_event_job error: #{e.message}"
  nil
end

def update_job_message2(conn, notiJobId, lines)
  return if notiJobId.nil?
  msg = lines.join("\n")
  conn.exec_params("UPDATE \"Jobs\" SET job_message2 = $1 WHERE job_id = $2", [msg, notiJobId])
rescue => e
  puts "WARN : update_job_message2 error: #{e.message}"
end

def process_backup_restore_job(stream, data, conn)
  lines = []
  eventType = data['Type']

  params = data['Parameters'] || []
  hash = params.map { |p| [p['Name'], p['Value']] }.to_h
  jobId = hash['JOB_ID'] || 'unknown'
  orgId = 'global'

  str = "INFO : [#{jobId}] : Processing job from stream [#{stream}] for event [#{eventType}]"
  puts(str)
  lines.push(str)

  notiJobId = create_noti_event_job(conn, eventType, hash)

  channels = get_noti_channels(conn, orgId)
  if channels.empty?
    str = "ERROR : [#{jobId}] : No enabled notification channel found for org [#{orgId}]"
    puts(str)
    lines.push(str)

    update_job_message2(conn, notiJobId, lines)
    return
  end

  matchedCount = 0
  channels.each do |channel|
    next unless channel_matches_event?(channel, eventType)

    matchedCount += 1
    notify_channel(channel, eventType, hash, lines, jobId)
  end

  str = "INFO : [#{jobId}] : Done processing job from stream [#{stream}], matched [#{matchedCount}] channel(s) for event [#{eventType}]"
  puts(str)
  lines.push(str)

  update_job_message2(conn, notiJobId, lines)
end

ADDJOB_SOURCED_TYPES = %w[SupportCase.Trigger PortalSession.Rejected TenantRegistration.Event].freeze

def process_notify_job(stream, data, conn)
  eventType = data['Type']

  if ADDJOB_SOURCED_TYPES.include?(eventType)
    process_addjob_sourced_job(stream, data, conn)
  else
    process_backup_restore_job(stream, data, conn)
  end
end

KNOWN_JOB_TYPES = %w[
  Backup.Done Restore.Success Restore.Failed SupportCase.Trigger PortalSession.Rejected TenantRegistration.Event
].freeze

def drain_pending(redis, group_name, consumer_name, streams, conn)
  ids     = Array.new(streams.size, '0')
  entries = redis.xreadgroup(group_name, consumer_name, streams, ids, count: 50) rescue nil
  return 0 unless entries
  count = 0
  entries.each do |stream, messages|
    messages.each do |id, fields|
      begin
        data = JSON.parse(fields['message']) rescue nil
        if data && KNOWN_JOB_TYPES.include?(data['Type'])
          process_notify_job(stream, data, conn)
        end
      rescue => e
        puts "WARN : drain error on #{id}: #{e.message}"
      ensure
        redis.xack(stream, group_name, id) rescue nil
        count += 1
      end
    end
  end
  count
end

$stdout.sync = true

environment   = ENV['ENVIRONMENT']
redisHost     = ENV['REDIS_HOST']
redisPort     = ENV['REDIS_PORT']
pgHost        = ENV['PG_HOST']
pgDb          = ENV['PG_DB']

group_name    = 'k8s-job-access-notify'
consumer_name = 'k8s-job-dispatcher-access-notify'
streams = [
  "JobSubmitted:#{environment}:Backup.Done",
  "JobSubmitted:#{environment}:Restore.Success",
  "JobSubmitted:#{environment}:Restore.Failed",
  "JobSubmitted:#{environment}:SupportCase.Trigger",
  "JobSubmitted:#{environment}:PortalSession.Rejected",
  "JobSubmitted:#{environment}:TenantRegistration.Event",
]

puts "INFO : ### job-dispatcher-access-notify starting"
puts "INFO : ### ENVIRONMENT=[#{environment}]"
puts "INFO : ### REDIS_HOST=[#{redisHost}]"

redis = Redis.new(host: redisHost, port: redisPort, read_timeout: 10, reconnect_attempts: 2)

streams.each do |stream_key|
  begin
    redis.xgroup(:create, stream_key, group_name, '$', mkstream: true)
    puts "INFO : ### Created group [#{group_name}] for stream [#{stream_key}]"
  rescue Redis::CommandError => e
    puts "INFO : ### Group already exists for [#{stream_key}]" if e.message.include?('BUSYGROUP')
  end
end

MAX_PG_RECONNECT = 3

conn = nil
pg_reconnect_count = 0

loop do
  begin
    if conn.nil? || conn.finished?
      puts "INFO : ### Connecting to PostgreSQL [#{pgHost}] [#{pgDb}]"
      conn = connect_db(pgHost, pgDb, ENV['PG_USER'], ENV['PG_PASSWORD'])
      if conn.nil?
        pg_reconnect_count += 1
        puts "ERROR : ### Unable to connect to PostgreSQL (#{pg_reconnect_count}/#{MAX_PG_RECONNECT})"
        if pg_reconnect_count >= MAX_PG_RECONNECT
          puts "ERROR : ### PG reconnect failed #{MAX_PG_RECONNECT} times — exiting"
          exit 1
        end
        sleep 10
        next
      end
      pg_reconnect_count = 0
      puts "INFO : ### Connected to PostgreSQL"
      n = drain_pending(redis, group_name, consumer_name, streams, conn)
      puts "INFO : ### Drained #{n} pending PEL message(s)" if n > 0
    end

    entries = redis.xreadgroup(
      group_name,
      consumer_name,
      streams,
      Array.new(streams.size, '>'),
      count: 10,
      block: 5000
    )

    next unless entries

    pg_failed = false
    entries.each do |stream, messages|
      break if pg_failed
      messages.each do |id, fields|
        break if pg_failed
        begin
          data = JSON.parse(fields['message']) rescue nil
          if data && KNOWN_JOB_TYPES.include?(data['Type'])
            process_notify_job(stream, data, conn)
          end
          redis.xack(stream, group_name, id) rescue nil
        rescue PG::Error => e
          puts "ERROR : ### PG error [#{id}]: #{e.message} — leaving in PEL for retry"
          begin; conn&.close; rescue; end
          conn = nil
          pg_failed = true
        rescue => e
          puts "ERROR : ### process error [#{id}]: #{e.message}"
          redis.xack(stream, group_name, id) rescue nil
        end
      end
    end

  rescue PG::Error => e
    pg_reconnect_count += 1
    puts "ERROR : ### PostgreSQL error: #{e.message} (#{pg_reconnect_count}/#{MAX_PG_RECONNECT})"
    if pg_reconnect_count >= MAX_PG_RECONNECT
      puts "ERROR : ### PG failed #{MAX_PG_RECONNECT} times — exiting"
      exit 1
    end
    begin; conn&.close; rescue; end
    conn = nil
    sleep 5

  rescue Redis::BaseError => e
    puts "ERROR : ### Redis error: #{e.message} — retrying in 5s"
    sleep 5

  rescue => e
    puts "ERROR : ### Unexpected error: #{e.message} — retrying in 5s"
    sleep 5
  end
end
