package.path = "lib/?.lua;spec/?.lua;" .. package.path

local histogram = require "resty.retry_budget.histogram"
local budget = require "resty.retry_budget.budget"
local fake = require "fake_dict"

local function lcg(seed)
    local s = seed
    return function()
        s = (1103515245 * s + 12345) % 2147483648
        return s / 2147483648
    end
end

describe("histogram", function()
    before_each(function()
        histogram._reset()
        budget._reset()
    end)

    local function env_at(now)
        local box = { now = now or 0 }
        local clock = function()
            return box.now
        end
        box.clock = clock
        box.dict = fake.new(clock)
        return box
    end

    local function estimator(name, box, opts)
        opts = opts or {}
        opts.dict = "retry_budget"
        opts.dict_obj = box.dict
        opts.clock = box.clock
        if opts.min_samples == nil then
            opts.min_samples = 1
        end
        return histogram.new(name, opts)
    end

    it("maps bucket edges", function()
        assert.equal(1, histogram.bucket_of(0 / 0))
        assert.equal(1, histogram.bucket_of(0.2))
        assert.equal(1, histogram.bucket_of(1))
        assert.equal(2, histogram.bucket_of(histogram.RATIO))
        assert.equal(1, histogram.bucket_of(histogram.RATIO - 1e-6))
        assert.equal(127, histogram.bucket_of(60000))
        assert.equal(128, histogram.bucket_of(70000))
        assert.equal(128, histogram.BUCKETS)
    end)

    it("reports sub-millisecond samples inside the 1 ms bucket", function()
        local box = env_at(1)
        local est = estimator("subms", box)
        assert.is_true(est:record(0.2))
        local p, err = est:percentile(50)
        assert.is_nil(err)
        assert.is_true(p >= 1)
        assert.is_true(p < histogram.RATIO)
    end)

    it("reuses key strings until the slot changes and shares one registry entry", function()
        local box = env_at(1.2)
        local a = estimator("lat", box)
        local b = estimator("lat", box)
        assert.is_true(rawequal(a._st, b._st))
        assert.is_true(a:record(8))
        local key = a._st.keys[histogram.bucket_of(8)]
        assert.is_true(b:record(9))
        assert.is_true(rawequal(key, a._st.keys[histogram.bucket_of(8)]))
        local p = b:percentile(50)
        assert.is_true(p > 1)
        box.now = 11.2
        assert.is_true(a:record(8))
        assert.is_false(rawequal(key, a._st.keys[histogram.bucket_of(8)]))
    end)

    it("refuses a percentile until min_samples and rejects a bad p", function()
        local box = env_at(2)
        local est = estimator("lat", box, { min_samples = 100 })
        for _ = 1, 10 do
            est:record(15)
        end
        local p, err = est:percentile(95)
        assert.is_nil(p)
        assert.equal("not enough samples", err)
        p, err = est:percentile(95, 5)
        assert.is_nil(err)
        assert.is_true(p > 10 and p < 20)
        p, err = est:percentile(95, -1)
        assert.is_nil(p)
        assert.is_truthy(err:find("min_samples"))
        p, err = est:percentile(0)
        assert.is_nil(p)
        assert.is_truthy(err:find("out of range"))
    end)

    it("arms refresh timers lazily, guards phases, retries, and parks when idle", function()
        local box = env_at(10)
        local est = estimator("timer_test", box, { window_sec = 20, slot_sec = 10 })
        local attempts = 0
        local last_cb
        local phase = "content"
        _G.ngx = {
            ERR = 3,
            log = function() end,
            get_phase = function()
                return phase
            end,
            timer = {
                at = function(_, cb)
                    attempts = attempts + 1
                    last_cb = cb
                    if phase == "set" then
                        error("API disabled in the context of set_by_lua*")
                    end
                    if attempts == 1 then
                        return nil, "too many pending timers"
                    end
                    return true
                end,
            },
        }
        -- record() alone does not start a background refresh timer.
        assert.is_true(est:record(12))
        assert.equal(0, attempts)

        phase = "set"
        assert.is_true(est:percentile(50) > 10)
        assert.equal(0, attempts)

        phase = "content"
        assert.is_true(est:percentile(50) > 10)
        assert.equal(1, attempts)
        assert.is_false(est._st.timer)

        box.now = 11
        assert.is_true(est:percentile(50) > 10)
        assert.equal(1, attempts)

        box.now = 16
        assert.is_true(est:percentile(50) > 10)
        assert.equal(2, attempts)
        assert.is_true(est._st.timer)

        -- Idle past window_sec stops rescheduling the timer.
        box.now = 40
        last_cb(false)
        assert.is_false(est._st.timer)
        assert.equal(2, attempts)
        _G.ngx = nil
    end)

    it("caches closed slots so intra-slot refreshes only read the active slot", function()
        local box = env_at(22)
        local gets = 0
        local orig_get = box.dict.get
        box.dict.get = function(d, k)
            gets = gets + 1
            return orig_get(d, k)
        end
        local est = estimator("slot_cache", box, { window_sec = 60, slot_sec = 10 })
        gets = 0
        assert.is_true(est:record(15))
        assert.equal(0, gets)

        -- First scan sums 6 slots * 128 = 768 keys.
        assert.is_true(est:percentile(95) > 10)
        assert.equal(6 * histogram.BUCKETS, gets)

        -- 2 seconds later inside the same 10s slot (and >1s into slot 2):
        -- prev_settled is true, so only the 128 active-slot keys are read.
        gets = 0
        box.now = 24
        assert.is_true(est:percentile(95) > 10)
        assert.equal(histogram.BUCKETS, gets)
    end)

    it("forgets samples that slide out of the window", function()
        local box = env_at(0.5)
        local est = estimator("lat", box, {
            window_sec = 60,
            slot_sec = 10,
            min_samples = 1,
        })
        assert.is_true(est:record(1000))
        local p = est:percentile(50)
        assert.is_true(p > 500 and p < 2000)
        box.now = 70.5
        p = est:percentile(50)
        assert.is_nil(p)
    end)

    it("tracks an exponential within 5 percent", function()
        local box = env_at(3)
        local est = estimator("exp", box, { min_samples = 1 })
        local rng = lcg(99)
        local mean = 40
        local n = 20000
        for _ = 1, n do
            local u = rng()
            if u < 1e-12 then
                u = 1e-12
            end
            est:record(-math.log(u) * mean)
        end
        local function exact(p)
            return -math.log(1 - p) * mean
        end
        local p50 = est:percentile(50)
        local p95 = est:percentile(95)
        local p99 = est:percentile(99)
        assert.near(exact(0.50), p50, exact(0.50) * 0.05)
        assert.near(exact(0.95), p95, exact(0.95) * 0.05)
        assert.near(exact(0.99), p99, exact(0.99) * 0.05)
    end)

    it("tracks a lognormal within 5 percent", function()
        local box = env_at(4)
        local est = estimator("ln", box, { min_samples = 1 })
        local rng = lcg(7)
        local mu, sigma = 3, 0.5
        local n = 20000
        for _ = 1, n do
            local u1 = rng()
            local u2 = rng()
            if u1 < 1e-12 then
                u1 = 1e-12
            end
            local z = math.sqrt(-2 * math.log(u1)) * math.cos(2 * math.pi * u2)
            est:record(math.exp(mu + sigma * z))
        end
        local function exact(p)
            -- rational approximation of inverse-normal, good to ~1e-4
            local function inv_norm(pp)
                local a = { 2.515517, 0.802853, 0.010328 }
                local b = { 1.432788, 0.189269, 0.001308 }
                local t = math.sqrt(-2 * math.log(pp < 0.5 and pp or (1 - pp)))
                local num = a[1] + a[2] * t + a[3] * t * t
                local den = 1 + b[1] * t + b[2] * t * t + b[3] * t * t * t
                local z = t - num / den
                if pp < 0.5 then
                    z = -z
                end
                return z
            end
            return math.exp(mu + sigma * inv_norm(p))
        end
        assert.near(exact(0.50), est:percentile(50), exact(0.50) * 0.05)
        assert.near(exact(0.95), est:percentile(95), exact(0.95) * 0.05)
        assert.near(exact(0.99), est:percentile(99), exact(0.99) * 0.05)
    end)

    it("retries name registration after a busy lock on histogram.new", function()
        local box = env_at(10)
        box.dict:set("rb:\0lock", "1", 30)
        local est = estimator("hist_only", box)
        assert.is_true(est._st.unindexed)
        assert.is_nil(box.dict:get("rb:\0names"))

        box.dict:delete("rb:\0lock")
        assert.is_true(est:record(25))
        assert.is_false(est._st.unindexed)
        local blob = box.dict:get("rb:\0names")
        assert.is_truthy(blob and blob:find("hist_only", 1, true))
    end)

    it("logs dict read errors and preserves cached counts on refresh failure", function()
        local logs = {}
        local saved = _G.ngx
        _G.ngx = {
            ERR = 3,
            WARN = 4,
            log = function(_, ...)
                local parts = {}
                for i = 1, select("#", ...) do
                    parts[i] = tostring(select(i, ...))
                end
                logs[#logs + 1] = table.concat(parts)
            end,
        }
        local box = env_at(20)
        local est = estimator("read_err", box, { min_samples = 1 })
        for _ = 1, 5 do
            assert.is_true(est:record(40))
        end
        local p50 = est:percentile(50)
        assert.is_true(p50 > 30 and p50 < 50)

        -- Advance past 1s throttle and fail dict:get mid-scan.
        box.now = 22
        local orig_get = box.dict.get
        local calls = 0
        box.dict.get = function(d, k)
            calls = calls + 1
            if calls == 5 then
                return nil, "bad zone"
            end
            return orig_get(d, k)
        end
        local p50_after = est:percentile(50)
        assert.equal(p50, p50_after)
        assert.equal(5, est:samples())
        assert.is_true(#logs >= 1)
        assert.is_truthy(logs[1]:find("histogram read failed: bad zone", 1, true))

        box.dict.get = orig_get
        _G.ngx = saved
    end)

    it("does not mutate st.clock or write hcfg in percentiles_for", function()
        local box = env_at(10)
        local orig_clock = box.clock
        local est = estimator("clock_keep", box, { min_samples = 1 })
        assert.is_true(est:record(20))

        local other_now = 10
        local other_clock = function() return other_now end
        local res = histogram.percentiles_for(box.dict, "retry_budget", "clock_keep", other_clock)
        assert.is_true(res.p50 > 15 and res.p50 < 25)
        assert.is_true(rawequal(orig_clock, est._st.clock))

        -- Cold worker reads hcfg without calling dict:set.
        histogram._reset()
        local sets = 0
        local orig_set = box.dict.set
        box.dict.set = function(d, k, v, ttl)
            sets = sets + 1
            return orig_set(d, k, v, ttl)
        end
        local cold = histogram.percentiles_for(box.dict, "retry_budget", "clock_keep", orig_clock)
        assert.is_true(cold.p50 > 15 and cold.p50 < 25)
        assert.equal(0, sets)
    end)
end)
