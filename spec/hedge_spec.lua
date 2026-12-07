package.path = "lib/?.lua;spec/?.lua;" .. package.path

local budget = require "resty.retry_budget.budget"
local histogram = require "resty.retry_budget.histogram"
local client = require "resty.retry_budget.client"
local hedge = require "resty.retry_budget.hedge"
local fake = require "fake_dict"

describe("hedge edge cases", function()
    local box

    local function clock()
        return box.now
    end

    local function make_client(name, opts)
        package.loaded["resty.http"] = {
            new = function()
                return { sock = {} }
            end,
        }
        package.loaded["resty.http_headers"] = {
            new = function()
                return {}
            end,
        }
        opts = opts or {}
        opts.dict = "retry_budget"
        opts.dict_obj = fake.new(clock)
        opts.clock = clock
        opts.random = function() return 0 end
        return client.new(name, opts)
    end

    before_each(function()
        budget._reset()
        histogram._reset()
        box = { now = 1000 }
        _G.ngx = {
            ERR = 3,
            WARN = 4,
            log = function() end,
            get_phase = function() return "content" end,
            sleep = function() end,
            now = clock,
            thread = {
                spawn = function(fn) return { fn = fn, alive = true } end,
                wait = function() return nil, "unexpected" end,
                kill = function(th) th.alive = false end,
            },
        }
    end)

    after_each(function()
        _G.ngx = nil
    end)

    it("validates max_hedges and falls back to sequential without spawning threads", function()
        local spawned = 0
        _G.ngx.thread.spawn = function(fn)
            spawned = spawned + 1
            return { fn = fn }
        end

        local cases = {
            { val = "1", want = "bad_max_hedges" },
            { val = -1, want = "bad_max_hedges" },
            { val = 1.5, want = "bad_max_hedges" },
            { val = 0 / 0, want = "bad_max_hedges" },
            { val = math.huge, want = "bad_max_hedges" },
            { val = 0, want = "max_hedges" },
        }
        for i, tc in ipairs(cases) do
            spawned = 0
            local c = make_client("bad_mh_" .. i, { max_attempts = 2 })
            c.sequential = function(_, _, _, meta)
                meta.attempts = 1
                meta.winner = 1
                return { status = 200, body = "ok", headers = {} }, nil, meta
            end
            local res, err, meta = c:request_uri("http://127.0.0.1/", nil, {
                hedge = { enabled = true, delay = 20, max_hedges = tc.val },
            })
            assert.is_nil(err)
            assert.equal(200, res.status)
            assert.equal(tc.want, meta.hedge_skipped)
            assert.equal(0, spawned)
        end
    end)

    it("does not duplicate deadline timers or prematurely flag deadline_exceeded", function()
        local spawned = 0
        _G.ngx.thread = {
            spawn = function(fn)
                spawned = spawned + 1
                return { id = spawned, fn = fn, alive = true }
            end,
            wait = function(...)
                local threads = { ... }
                -- First thread is attempt 1 (returns 200 before deadline).
                for i = 1, #threads do
                    local th = threads[i]
                    if th.id == 2 then
                        box.now = box.now + 0.05
                        local pkt = th.fn()
                        th.alive = false
                        return true, pkt
                    end
                end
                return nil, "unexpected"
            end,
            kill = function(th)
                th.alive = false
            end,
        }

        local c = make_client("no_dup_timer", {
            max_attempts = 2,
            deadline_ms = 100,
        })
        c.attempt = function()
            return { status = 200, body = "ok", headers = {} }, nil,
                   { set_keepalive = function() return true end, close = function() end },
                   50, "response", "ok"
        end

        local meta = {
            attempts = 0,
            hedged = false,
            budget_exhausted = false,
            winner = nil,
            retry_skipped = nil,
            hedge_skipped = nil,
            deadline_exceeded = false,
        }
        -- delay = 200ms > deadline_ms = 100ms: only deadline_timer + attempt 1
        -- should be spawned (2 threads total, NOT a redundant hedge timer).
        local res, err, out = hedge.run(c, "http://127.0.0.1/", {},
            { enabled = true, delay = 200, max_hedges = 1 }, meta, 100, box.now, {})
        assert.is_nil(err)
        assert.equal(200, res.status)
        assert.is_false(out.deadline_exceeded)
        assert.equal(2, spawned)
    end)

    it("does not spawn a hedge when the hedge timer sleep fails", function()
        local attempts = 0
        local next_id = 0
        _G.ngx.sleep = function()
            error("exiting")
        end
        _G.ngx.thread = {
            spawn = function(fn)
                next_id = next_id + 1
                return { id = next_id, fn = fn, alive = true }
            end,
            wait = function(...)
                local list = { ... }
                -- First wakeup: hedge timer (id=2) errors in ngx.sleep.
                -- Second wakeup: attempt 1 (id=1) returns 200 OK.
                for i = 1, #list do
                    if list[i].id == 2 and list[i].alive then
                        list[i].alive = false
                        return true, list[i].fn()
                    end
                end
                for i = 1, #list do
                    if list[i].id == 1 and list[i].alive then
                        list[i].alive = false
                        return true, list[i].fn()
                    end
                end
                return nil, "no thread"
            end,
            kill = function(th)
                th.alive = false
            end,
        }

        local c = make_client("timer_err", { max_attempts = 2 })
        c.attempt = function()
            attempts = attempts + 1
            return { status = 200, body = "ok", headers = {} }, nil,
                   { set_keepalive = function() return true end, close = function() end },
                   10, "response", "ok"
        end

        local res, err, meta = c:request_uri("http://127.0.0.1/", nil, {
            hedge = { enabled = true, delay = 20, max_hedges = 1 },
        })
        assert.is_nil(err)
        assert.equal(200, res.status)
        assert.equal(1, attempts)
        assert.is_false(meta.hedged)
        assert.equal("timer", meta.hedge_skipped)
    end)

    it("catches deadline_timer sleep errors via pcall without falsely setting deadline_exceeded", function()
        local next_id = 0
        local killed = 0
        _G.ngx.sleep = function()
            error("client aborted")
        end
        _G.ngx.thread = {
            spawn = function(fn)
                next_id = next_id + 1
                return { id = next_id, fn = fn, alive = true }
            end,
            wait = function(...)
                local list = { ... }
                -- Trigger deadline_timer (id=1) error before deadline elapses.
                for i = 1, #list do
                    if list[i].id == 1 then
                        list[i].alive = false
                        return true, list[i].fn()
                    end
                end
                return nil, "no thread"
            end,
            kill = function(th)
                if th.alive then
                    th.alive = false
                    killed = killed + 1
                end
            end,
        }

        local c = make_client("dtimer_err", {
            max_attempts = 2,
            deadline_ms = 500,
        })
        local res, err, meta = c:request_uri("http://127.0.0.1/", nil, {
            hedge = { enabled = true, delay = 50, max_hedges = 1 },
        })
        assert.is_nil(res)
        assert.is_truthy(err and err:find("client aborted", 1, true))
        assert.is_false(meta.deadline_exceeded)
        assert.is_true(killed >= 1)
    end)
end)
