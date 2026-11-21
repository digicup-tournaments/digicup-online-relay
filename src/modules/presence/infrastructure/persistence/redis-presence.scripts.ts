export const PRESENCE_REDIS_KEYS = {
  onlineUsers: 'presence:online_users',
  connectionToUser: 'presence:connection:user',
  connectionLeases: 'presence:connections:leases',
  recentEvents: 'presence:events:recent',
  stateChangedChannel: 'presence:state_changed',
  statusUpdatedChannel: 'presence:status_updated',
  userConnectionsPrefix: 'presence:user:',
  userConnectionsSuffix: ':connections',
  userConnections(userId: string): string {
    return `${this.userConnectionsPrefix}${userId}${this.userConnectionsSuffix}`;
  },
} as const;

/**
 * Atomically registers a WebSocket connection for a user, assigns its lease expiration,
 * prunes any already-expired sibling connections for accurate counts, and reports
 * whether the user transitioned from offline -> online.
 */
export const REGISTER_CONNECTION_LUA = `
local onlineUsersKey = KEYS[1]
local connUserHashKey = KEYS[2]
local leasesZsetKey = KEYS[3]

local userId = ARGV[1]
local connectionId = ARGV[2]
local nowMs = tonumber(ARGV[3])
local expiresAtMs = tonumber(ARGV[4])
local prefix = ARGV[5]
local suffix = ARGV[6]

local userConnsKey = prefix .. userId .. suffix

local previousUserId = redis.call('HGET', connUserHashKey, connectionId)
if previousUserId and previousUserId ~= userId then
  local prevUserConnsKey = prefix .. previousUserId .. suffix
  redis.call('SREM', prevUserConnsKey, connectionId)
  if redis.call('SCARD', prevUserConnsKey) == 0 then
    redis.call('DEL', prevUserConnsKey)
    redis.call('SREM', onlineUsersKey, previousUserId)
  end
end

local existingConns = redis.call('SMEMBERS', userConnsKey)
for _, existingConnId in ipairs(existingConns) do
  if existingConnId ~= connectionId then
    local score = redis.call('ZSCORE', leasesZsetKey, existingConnId)
    if (not score) or (tonumber(score) <= nowMs) then
      redis.call('SREM', userConnsKey, existingConnId)
      redis.call('HDEL', connUserHashKey, existingConnId)
      redis.call('ZREM', leasesZsetKey, existingConnId)
    end
  end
end

local wasOnline = redis.call('SISMEMBER', onlineUsersKey, userId)

redis.call('HSET', connUserHashKey, connectionId, userId)
redis.call('ZADD', leasesZsetKey, expiresAtMs, connectionId)
redis.call('SADD', userConnsKey, connectionId)
redis.call('SADD', onlineUsersKey, userId)

local activeCount = redis.call('SCARD', userConnsKey)
local statusChanged = 0
if wasOnline == 0 then
  statusChanged = 1
end

return { statusChanged, activeCount }
`;

/**
 * Atomically removes a connection, prunes any already-expired sibling connections,
 * and transitions the user to offline if and only if zero active connections remain.
 */
export const UNREGISTER_CONNECTION_LUA = `
local onlineUsersKey = KEYS[1]
local connUserHashKey = KEYS[2]
local leasesZsetKey = KEYS[3]

local connectionId = ARGV[1]
local nowMs = tonumber(ARGV[2])
local prefix = ARGV[3]
local suffix = ARGV[4]

local userId = redis.call('HGET', connUserHashKey, connectionId)
if not userId then
  redis.call('ZREM', leasesZsetKey, connectionId)
  return { 0, '', 0, 0 }
end

local userConnsKey = prefix .. userId .. suffix

redis.call('HDEL', connUserHashKey, connectionId)
redis.call('ZREM', leasesZsetKey, connectionId)
redis.call('SREM', userConnsKey, connectionId)

local remainingConns = redis.call('SMEMBERS', userConnsKey)
for _, siblingConnId in ipairs(remainingConns) do
  local score = redis.call('ZSCORE', leasesZsetKey, siblingConnId)
  if (not score) or (tonumber(score) <= nowMs) then
    redis.call('SREM', userConnsKey, siblingConnId)
    redis.call('HDEL', connUserHashKey, siblingConnId)
    redis.call('ZREM', leasesZsetKey, siblingConnId)
  end
end

local activeCount = redis.call('SCARD', userConnsKey)
local statusChanged = 0

if activeCount == 0 then
  redis.call('DEL', userConnsKey)
  local removed = redis.call('SREM', onlineUsersKey, userId)
  if removed == 1 then
    statusChanged = 1
  end
end

return { 1, userId, statusChanged, activeCount }
`;

/**
 * Atomically extends the lease TTL of an active connection only if it is still registered.
 * Never resurrects an already-removed connection.
 */
export const RENEW_LEASE_LUA = `
local connUserHashKey = KEYS[1]
local leasesZsetKey = KEYS[2]

local connectionId = ARGV[1]
local expiresAtMs = tonumber(ARGV[2])

local userId = redis.call('HGET', connUserHashKey, connectionId)
if not userId then
  return 0
end

redis.call('ZADD', leasesZsetKey, expiresAtMs, connectionId)
return 1
`;

/**
 * Atomically sweeps up to batchSize expired connection leases and returns
 * the count of reaped connections along with the exact list of users whose
 * effective presence transitioned to offline.
 * Safe for concurrent execution across multiple LiveService instances.
 */
export const REAP_EXPIRED_CONNECTIONS_LUA = `
local onlineUsersKey = KEYS[1]
local connUserHashKey = KEYS[2]
local leasesZsetKey = KEYS[3]

local nowMs = tonumber(ARGV[1])
local batchSize = tonumber(ARGV[2])
local prefix = ARGV[3]
local suffix = ARGV[4]

local expiredConns = redis.call('ZRANGEBYSCORE', leasesZsetKey, '-inf', nowMs, 'LIMIT', 0, batchSize)
local reapedCount = 0
local offlineUsers = {}
local offlineSeen = {}

for _, connectionId in ipairs(expiredConns) do
  local removedLease = redis.call('ZREM', leasesZsetKey, connectionId)
  local userId = redis.call('HGET', connUserHashKey, connectionId)

  if removedLease == 1 or userId then
    reapedCount = reapedCount + 1
  end

  if userId then
    redis.call('HDEL', connUserHashKey, connectionId)
    local userConnsKey = prefix .. userId .. suffix
    redis.call('SREM', userConnsKey, connectionId)

    local remaining = redis.call('SMEMBERS', userConnsKey)
    for _, remConnId in ipairs(remaining) do
      local score = redis.call('ZSCORE', leasesZsetKey, remConnId)
      if (not score) or (tonumber(score) <= nowMs) then
        redis.call('SREM', userConnsKey, remConnId)
        redis.call('HDEL', connUserHashKey, remConnId)
        redis.call('ZREM', leasesZsetKey, remConnId)
        reapedCount = reapedCount + 1
      end
    end

    if redis.call('SCARD', userConnsKey) == 0 then
      redis.call('DEL', userConnsKey)
      local removedOnline = redis.call('SREM', onlineUsersKey, userId)
      if removedOnline == 1 and not offlineSeen[userId] then
        offlineSeen[userId] = true
        table.insert(offlineUsers, userId)
      end
    end
  end
end

return { reapedCount, offlineUsers }
`;

export const GET_USER_PRESENCE_LUA = `
local onlineUsersKey = KEYS[1]
local userConnsKey = KEYS[2]
local userId = ARGV[1]

local isOnline = redis.call('SISMEMBER', onlineUsersKey, userId)
local connIds = redis.call('SMEMBERS', userConnsKey)
table.sort(connIds)

return { isOnline, #connIds, connIds }
`;

export const GET_USERS_PRESENCE_STATUSES_LUA = `
local onlineUsersKey = KEYS[1]
local results = {}

for i = 1, #ARGV do
  local userId = ARGV[i]
  local isOnline = redis.call('SISMEMBER', onlineUsersKey, userId)
  results[i] = isOnline
end

return results
`;

export const GET_PRESENCE_SNAPSHOT_LUA = `
local onlineUsersKey = KEYS[1]
local prefix = ARGV[1]
local suffix = ARGV[2]

local userIds = redis.call('SMEMBERS', onlineUsersKey)
table.sort(userIds)

local users = {}
local totalConnections = 0

for _, userId in ipairs(userIds) do
  local userConnsKey = prefix .. userId .. suffix
  local connIds = redis.call('SMEMBERS', userConnsKey)
  table.sort(connIds)
  local count = #connIds
  if count > 0 then
    totalConnections = totalConnections + count
    table.insert(users, { userId, count, connIds })
  end
end

return { #users, totalConnections, users }
`;
