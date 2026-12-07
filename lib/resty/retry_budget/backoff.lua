-- Full jitter: delay is uniform in [0, min(max_ms, base_ms * 2^(attempt-1))].
-- `attempt` is how many attempts have already failed (1 after the first failure).

local floor = math.floor
local match = string.match
local pcall = pcall
local random = math.random
local require = require
local tonumber = tonumber
local tostring = tostring
local type = type
local os_time = os.time

local bit_ok, bit = pcall(require, "bit")
local bxor = bit_ok and bit.bxor
local lshift = bit_ok and bit.lshift
local rshift = bit_ok and bit.rshift
local band = bit_ok and bit.band

local _M = {}

local rng_state
local rng_pid
local rng_salt = 0

local function mix32(x)
    x = x % 4294967296
    if bit_ok then
        x = bxor(x, rshift(x, 16)) % 4294967296
        x = (x * 1664525 + 1013904223) % 4294967296
        x = bxor(x, rshift(x, 13)) % 4294967296
        x = (x * 1664525 + 1013904223) % 4294967296
        x = bxor(x, rshift(x, 16))
        return band(x, 0xffffffff)
    end
    x = (x * 1664525 + 1013904223) % 4294967296
    x = (x * 1664525 + 1013904223) % 4294967296
    return x
end

local function addr_entropy()
    local s = tostring({})
    local hex = match(s, "0x(%x+)")
    if hex then
        return tonumber(hex:sub(-8), 16) or 0
    end
    return 0
end

local function seed_rng(pid)
    rng_salt = rng_salt + 1
    local n = ngx
    local t_ms
    if n and n.now then
        t_ms = floor(n.now() * 1000)
    else
        t_ms = os_time() * 1000
    end
    local wid = 0
    if n and n.worker and n.worker.id then
        wid = n.worker.id() or 0
    end
    local h = mix32((pid or 0) + wid * 2654435761)
    h = mix32(h + t_ms)
    h = mix32(h + addr_entropy() + rng_salt * 2246822519)
    if pid == nil then
        h = mix32(h + floor(random() * 4294967296))
    end
    if h == 0 then
        h = 2463534242
    end
    rng_state = h
    rng_pid = pid
end

-- Per-worker PRNG in [0, 1). Avoids forked nginx workers inheriting an
-- identical math.random sequence without mutating global math.randomseed.
function _M.default_random()
    local n = ngx
    local pid
    if n and n.worker and n.worker.pid then
        pid = n.worker.pid()
    end
    if rng_state == nil or (pid ~= nil and pid ~= rng_pid) then
        seed_rng(pid)
    end
    local x = rng_state
    if bit_ok then
        x = bxor(x, lshift(x, 13))
        x = bxor(x, rshift(x, 17))
        x = bxor(x, lshift(x, 5))
        if x == 0 then
            x = 2463534242
        end
        rng_state = x
        if x < 0 then
            x = x + 4294967296
        end
        return x / 4294967296
    end
    x = (1664525 * x + 1013904223) % 4294967296
    rng_state = x
    return x / 4294967296
end

function _M._reset()
    rng_state = nil
    rng_pid = nil
end

function _M.delay_ms(attempt, base_ms, max_ms, rand_fn)
    if attempt < 1 then
        attempt = 1
    elseif attempt > 64 then
        attempt = 64
    end
    local cap = base_ms * (2 ^ (attempt - 1))
    if cap ~= cap or cap > max_ms then
        cap = max_ms
    end
    if cap < 0 then
        cap = 0
    end
    local r = (rand_fn or _M.default_random)()
    if r < 0 then
        r = 0
    elseif r > 1 then
        r = 1
    end
    return r * cap
end

-- Delta-seconds, or an HTTP-date via ngx.parse_http_time.
-- Returns milliseconds from `now`, or nil when the header is unusable.
function _M.retry_after_ms(header, now)
    if type(header) ~= "string" then
        return nil
    end
    header = match(header, "^[ \t]*(.-)[ \t]*$")
    if header == "" then
        return nil
    end
    if match(header, "^%d+$") then
        return tonumber(header) * 1000
    end
    local n = ngx
    if not n or not n.parse_http_time then
        return nil
    end
    local epoch = n.parse_http_time(header)
    if not epoch then
        return nil
    end
    local delta = (epoch - now) * 1000
    if delta < 0 then
        delta = 0
    end
    return delta
end

return _M
