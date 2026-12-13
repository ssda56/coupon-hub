-- Compensation Lua script: rolls back stock and user claim count if async DB persistence permanently fails.
-- KEYS[1]: coupon:tpl:stock:{template_id}
-- KEYS[2]: coupon:tpl:users:{template_id}
-- ARGV[1]: user_id

local stock_key = KEYS[1]
local users_key = KEYS[2]
local user_id = ARGV[1]

local claimed = tonumber(redis.call('HGET', users_key, user_id) or '0')
if claimed <= 0 then
    return {0, tonumber(redis.call('GET', stock_key) or '0')}
end

local new_stock = redis.call('INCR', stock_key)
if claimed == 1 then
    redis.call('HDEL', users_key, user_id)
else
    redis.call('HINCRBY', users_key, user_id, -1)
end

return {1, new_stock}
