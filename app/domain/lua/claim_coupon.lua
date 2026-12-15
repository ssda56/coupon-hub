-- Atomic coupon claim script: validates template window, user limit, and stock in one RTT.
-- KEYS[1]: coupon:tpl:meta:{template_id}   (Hash: valid_start_ts, valid_end_ts, limit_per_user, status)
-- KEYS[2]: coupon:tpl:stock:{template_id}  (String: remaining stock integer)
-- KEYS[3]: coupon:tpl:users:{template_id}  (Hash: user_id -> claimed_count)
-- ARGV[1]: user_id
-- ARGV[2]: current_unix_ts (seconds)
--
-- Returns: {code, claim_seq, remaining_stock}
--   code 0 = OK
--   code 1 = TEMPLATE_NOT_FOUND
--   code 2 = NOT_IN_VALID_WINDOW
--   code 3 = SOLD_OUT
--   code 4 = LIMIT_EXCEEDED

local meta_key = KEYS[1]
local stock_key = KEYS[2]
local users_key = KEYS[3]
local user_id = ARGV[1]
local now_ts = tonumber(ARGV[2])

if redis.call('EXISTS', meta_key) == 0 then
    return {1, 0, 0}
end

local valid_start = tonumber(redis.call('HGET', meta_key, 'valid_start_ts') or '0')
local valid_end = tonumber(redis.call('HGET', meta_key, 'valid_end_ts') or '0')
local limit_per_user = tonumber(redis.call('HGET', meta_key, 'limit_per_user') or '1')

if now_ts < valid_start or now_ts > valid_end then
    return {2, 0, tonumber(redis.call('GET', stock_key) or '0')}
end

local claimed = tonumber(redis.call('HGET', users_key, user_id) or '0')
if claimed >= limit_per_user then
    return {4, claimed, tonumber(redis.call('GET', stock_key) or '0')}
end

local stock = tonumber(redis.call('GET', stock_key) or '0')
if stock <= 0 then
    return {3, claimed, 0}
end

local new_stock = redis.call('DECR', stock_key)
local new_claimed = redis.call('HINCRBY', users_key, user_id, 1)
local users_ttl = redis.call('TTL', users_key)
if users_ttl == -1 then
    local stock_ttl = redis.call('TTL', stock_key)
    if stock_ttl > 0 then
        redis.call('EXPIRE', users_key, stock_ttl)
    else
        redis.call('EXPIRE', users_key, math.max(valid_end - now_ts + 86400, 1))
    end
end
return {0, new_claimed, new_stock}
