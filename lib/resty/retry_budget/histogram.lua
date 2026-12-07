local log = require "resty.retry_budget.log"

local ceil = math.ceil
local floor = math.floor
local huge = math.huge
local mlog = math.log
local pairs = pairs
local pcall = pcall
local require = require
local setmetatable = setmetatable
local tonumber = tonumber
local tostring = tostring
local type = type
local loaded = package.loaded

local _M = {}

local LN = mlog(2) / 8
local MIN_MS = 1
local MAX_MS = 60000
local RATIO = 2 ^ (1 / 8)
local N_FINITE = ceil(mlog(MAX_MS / MIN_MS) / LN)
local N = N_FINITE + 1

local LOWER = {}
for k = 1, N do
    LOWER[k] = MIN_MS * (RATIO ^ (k - 1))
end

_M.BUCKETS = N
_M.MIN_MS = MIN_MS
_M.MAX_MS = MAX_MS
_M.RATIO = RATIO

-- Samples under 1 ms share bucket 1, whose lower edge is 1 ms, so a
-- percentile never comes back below 1 ms.
function _M.bucket_of(ms)
    if type(ms) ~= "number" or ms ~= ms or ms < MIN_MS then
        return 1
    end
    local x = mlog(ms / MIN_MS) / LN
    local k = floor(x + 1e-10) + 1
    if k < 1 then
        return 1
    end
    if k > N then
        return N
    end
    return k
end

local registry = {}

local function reg_key(zone, name)
    return zone .. "\0" .. name
end

local function default_clock()
    return ngx.now()
end

function _M._reset()
    for k in pairs(registry) do
        registry[k] = nil
    end
end

local function state_for(zone, name)
    local key = reg_key(zone, name)
    local st = registry[key]
    if not st then
        local closed_counts = {}
        local prev_counts = {}
        local counts = {}
        local work_closed = {}
        local work_prev = {}
        local work_counts = {}
        for i = 1, N do
            closed_counts[i] = 0
            prev_counts[i] = 0
            counts[i] = 0
            work_closed[i] = 0
            work_prev[i] = 0
            work_counts[i] = 0
        end
        st = {
            zone = zone,
            name = name,
            keys = {},
            prev_keys = {},
            work_prev_keys = {},
            slot = nil,
            closed_slot = nil,
            prev_settled = true,
            closed_counts = closed_counts,
            prev_counts = prev_counts,
            counts = counts,
            work_closed = work_closed,
            work_prev = work_prev,
            work_counts = work_counts,
            total = 0,
            refreshed_at = -huge,
            last_query_at = -huge,
            timer = false,
            have_counts = false,
            unindexed = false,
            hcfg = nil,
        }
        registry[key] = st
    end
    return st
end

local function read_num(dict, key)
    local v, err = dict:get(key)
    if v == nil and type(err) == "string" then
        return nil, err
    end
    if type(v) ~= "number" then
        return 0
    end
    return v
end

local function try_register(st, now)
    local budget = loaded["resty.retry_budget.budget"]
        or require "resty.retry_budget.budget"
    local rok, rerr = budget.register_name(st.dict, st.zone, st.name)
    if rok then
        st.unindexed = false
        return true
    end
    st.unindexed = true
    if rerr and rerr ~= "busy" then
        log.warn(st.dict, st.name, "dict_op",
                 "name registration failed: " .. rerr, now or st.clock())
    end
    return false
end

local function ensure_keys(st, slot)
    if st.slot == slot and st.keys[1] then
        return
    end
    local base = st.prefix .. slot .. ":"
    local keys = st.keys
    for i = 1, N do
        keys[i] = base .. i
    end
    st.slot = slot
end

local function refresh(st, now)
    if st.have_counts and (now - st.refreshed_at) < 1 then
        return true
    end
    local slot = floor(now / st.slot_sec)
    ensure_keys(st, slot)
    local nslots = floor(st.window_sec / st.slot_sec)
    local dict = st.dict

    if st.closed_slot ~= slot then
        local work_closed = st.work_closed
        local work_prev = st.work_prev
        local work_prev_keys = st.work_prev_keys
        for i = 1, N do
            work_closed[i] = 0
            work_prev[i] = 0
        end
        local from = slot - nslots + 1
        local to = slot - 1
        for s = from, to do
            local base = st.prefix .. s .. ":"
            if s == to then
                for i = 1, N do
                    local k = base .. i
                    work_prev_keys[i] = k
                    local v, err = read_num(dict, k)
                    if err then
                        log.warn(dict, st.name, "dict_op",
                                 "histogram read failed: " .. err, now)
                        return nil, err
                    end
                    work_prev[i] = v
                    work_closed[i] = work_closed[i] + v
                end
            else
                for i = 1, N do
                    local v, err = read_num(dict, base .. i)
                    if err then
                        log.warn(dict, st.name, "dict_op",
                                 "histogram read failed: " .. err, now)
                        return nil, err
                    end
                    work_closed[i] = work_closed[i] + v
                end
            end
        end
        st.closed_counts, st.work_closed = work_closed, st.closed_counts
        st.prev_counts, st.work_prev = work_prev, st.prev_counts
        st.prev_keys, st.work_prev_keys = work_prev_keys, st.prev_keys
        st.closed_slot = slot
        st.prev_settled = (nslots < 2) or ((now - slot * st.slot_sec) >= 1)
    elseif not st.prev_settled then
        local prev_keys = st.prev_keys
        local work_prev = st.work_prev
        for i = 1, N do
            local v, err = read_num(dict, prev_keys[i])
            if err then
                log.warn(dict, st.name, "dict_op",
                         "histogram read failed: " .. err, now)
                return nil, err
            end
            work_prev[i] = v
        end
        local closed = st.closed_counts
        local prev = st.prev_counts
        for i = 1, N do
            closed[i] = closed[i] - prev[i] + work_prev[i]
        end
        st.prev_counts, st.work_prev = work_prev, prev
        if (now - slot * st.slot_sec) >= 1 then
            st.prev_settled = true
        end
    end

    local closed = st.closed_counts
    local keys = st.keys
    local work_counts = st.work_counts
    local total = 0
    for i = 1, N do
        local v, err = read_num(dict, keys[i])
        if err then
            log.warn(dict, st.name, "dict_op",
                     "histogram read failed: " .. err, now)
            return nil, err
        end
        local c = closed[i] + v
        work_counts[i] = c
        total = total + c
    end
    st.counts, st.work_counts = work_counts, st.counts
    st.total = total
    st.refreshed_at = now
    st.have_counts = true
    return true
end

local function ensure_timer(st)
    if st.timer then
        return
    end
    local n = ngx
    if not n or not n.timer or not n.timer.at then
        return
    end
    if n.get_phase then
        local phase = n.get_phase()
        if phase == "init" or phase == "set" then
            return
        end
    end
    local now_check = st.clock()
    if st.timer_retry_at and now_check < st.timer_retry_at then
        return
    end
    local pok, ok, err = pcall(n.timer.at, 1, function(premature)
        if premature then
            st.timer = false
            return
        end
        local now = st.clock()
        if (now - st.last_query_at) > st.window_sec then
            st.timer = false
            return
        end
        refresh(st, now)
        st.timer = false
        ensure_timer(st)
    end)
    if not pok then
        err = ok
        ok = nil
    end
    if ok then
        st.timer = true
        st.timer_retry_at = nil
    else
        st.timer_retry_at = now_check + 5
        log.warn(st.dict, st.name, "timer",
                 "histogram refresh timer failed: " .. tostring(err or ""),
                 now_check)
    end
end

local function quantile(st, p, min_samples)
    local need = min_samples
    if need == nil then
        need = st.min_samples
    end
    if st.total == 0 or st.total < need then
        return nil, "not enough samples"
    end
    local target = ceil(p / 100 * st.total)
    local cum = 0
    for k = 1, N do
        local c = st.counts[k]
        if c > 0 and cum + c >= target then
            local frac = (target - cum - 0.5) / c
            if frac < 0 then
                frac = 0
            elseif frac > 1 then
                frac = 1
            end
            return LOWER[k] * (RATIO ^ frac)
        end
        cum = cum + c
    end
    return MAX_MS
end

local mt = { __index = _M }

function _M.new(name, opts)
    if type(name) ~= "string" or #name < 1 or #name > 64
        or not name:match("^[%w%._%%-]+$") then
        return nil, "retry-budget: name must be 1..64 bytes of [A-Za-z0-9._%-]"
    end
    opts = opts or {}

    local window = opts.window_sec or 60
    local slot = opts.slot_sec or 10
    if type(window) ~= "number" or window ~= floor(window)
        or window < 1 or window > 3600 then
        return nil, "retry-budget: histogram window_sec must be an integer in 1..3600"
    end
    if type(slot) ~= "number" or slot ~= floor(slot) or slot < 1
        or window % slot ~= 0 then
        return nil, "retry-budget: slot_sec must divide window_sec"
    end

    local min_samples = opts.min_samples
    if min_samples == nil then
        min_samples = 100
    end
    if type(min_samples) ~= "number" or min_samples < 0
        or min_samples ~= floor(min_samples) then
        return nil, "retry-budget: min_samples must be an integer >= 0"
    end

    local dict = opts.dict_obj
    local zone = opts.dict
    if dict == nil then
        if type(zone) ~= "string" or zone == "" then
            return nil, "retry-budget: dict name required"
        end
        if not loaded["resty.core.shdict"] then
            local core_ok, core_err = pcall(require, "resty.core.shdict")
            if not core_ok then
                return nil, "retry-budget: resty.core.shdict required: " .. core_err
            end
        end
        local shared = ngx.shared
        dict = shared and shared[zone]
        if not dict then
            return nil, "retry-budget: shared dict \"" .. zone .. "\" not found"
        end
    else
        if type(zone) ~= "string" or zone == "" then
            zone = "test"
        end
    end

    local st = state_for(zone, name)
    local window_changed = st.window_sec ~= window or st.slot_sec ~= slot
        or st.dict ~= dict
    if st.dict ~= dict then
        st.hcfg = nil
    end
    st.dict = dict
    st.clock = opts.clock or default_clock
    st.window_sec = window
    st.slot_sec = slot
    st.min_samples = min_samples
    st.ttl = window + slot
    st.prefix = "rb:" .. name .. ":L:"
    if window_changed then
        st.have_counts = false
        st.refreshed_at = -huge
        st.slot = nil
        st.closed_slot = nil
        st.prev_settled = true
    end

    try_register(st)
    local hcfg_str = window .. "," .. slot .. "," .. min_samples
    if st.hcfg ~= hcfg_str then
        if dict:set("rb:" .. name .. ":hcfg", hcfg_str) then
            st.hcfg = hcfg_str
        end
    end

    return setmetatable({ _st = st, name = name, zone = zone }, mt)
end

function _M.record(self, ms)
    if type(ms) ~= "number" or ms ~= ms then
        return nil, "retry-budget: latency must be a number"
    end
    local st = self._st
    local now = st.clock()
    if st.unindexed then
        try_register(st, now)
    end
    local slot = floor(now / st.slot_sec)
    ensure_keys(st, slot)
    local b = _M.bucket_of(ms)
    local newval, err, forcible = st.dict:incr(st.keys[b], 1, 0, st.ttl)
    if not newval then
        log.warn(st.dict, st.name, "dict_op",
                 "histogram incr failed: " .. (err or ""), now)
        return nil, err
    end
    if forcible then
        log.warn(st.dict, st.name, "dict_full",
                 "shared dict evicted live entries", now)
    end
    return true
end

function _M.samples(self)
    local st = self._st
    local now = st.clock()
    if st.unindexed then
        try_register(st, now)
    end
    st.last_query_at = now
    refresh(st, now)
    ensure_timer(st)
    return st.total
end

function _M.percentile(self, p, min_samples)
    if type(p) ~= "number" or not (p >= 1 and p <= 100) then
        return nil, "retry-budget: percentile out of range"
    end
    if min_samples ~= nil and (type(min_samples) ~= "number"
        or min_samples < 0
        or min_samples ~= floor(min_samples)) then
        return nil, "retry-budget: min_samples must be an integer >= 0"
    end
    local st = self._st
    local now = st.clock()
    if st.unindexed then
        try_register(st, now)
    end
    st.last_query_at = now
    refresh(st, now)
    ensure_timer(st)
    return quantile(st, p, min_samples)
end

local function parse_hcfg(raw)
    if type(raw) ~= "string" then
        return nil
    end
    local w, s, m = raw:match("^(%d+),(%d+),(%d+)$")
    w, s, m = tonumber(w), tonumber(s), tonumber(m)
    if not w or not s or not m or w < 1 or w > 3600 or s < 1
        or w % s ~= 0 or m < 0 then
        return nil
    end
    return w, s, m
end

function _M.percentiles_for(dict, zone, name, clock)
    local empty = { p50 = nil, p95 = nil, p99 = nil }
    local st = registry[reg_key(zone, name)]
    if not st or st.dict ~= dict then
        local raw_hcfg = dict:get("rb:" .. name .. ":hcfg")
        local w, s, m = parse_hcfg(raw_hcfg)
        if not w then
            return empty
        end
        st = state_for(zone, name)
        st.dict = dict
        st.clock = clock or default_clock
        st.window_sec = w
        st.slot_sec = s
        st.min_samples = m
        st.ttl = w + s
        st.prefix = "rb:" .. name .. ":L:"
        st.hcfg = raw_hcfg
        st.have_counts = false
        st.refreshed_at = -huge
        st.slot = nil
        st.closed_slot = nil
        st.prev_settled = true
    end
    refresh(st, (clock or st.clock)())
    return {
        p50 = quantile(st, 50),
        p95 = quantile(st, 95),
        p99 = quantile(st, 99),
    }
end

return _M
