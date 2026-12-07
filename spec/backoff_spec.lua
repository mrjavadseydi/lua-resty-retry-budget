package.path = "lib/?.lua;spec/?.lua;" .. package.path

local backoff = require "resty.retry_budget.backoff"

describe("backoff", function()
    it("stays inside full-jitter bounds", function()
        assert.equal(0, backoff.delay_ms(1, 25, 1000, function()
            return 0
        end))
        local almost = backoff.delay_ms(1, 25, 1000, function()
            return 0.999999
        end)
        assert.is_true(almost > 24 and almost < 25)

        local third = backoff.delay_ms(3, 25, 1000, function()
            return 1
        end)
        assert.equal(100, third)

        assert.equal(1000, backoff.delay_ms(8, 25, 1000, function()
            return 1
        end))
        assert.equal(1000, backoff.delay_ms(20, 25, 1000, function()
            return 1
        end))
        assert.equal(0, backoff.delay_ms(2000, 0, 1000, function()
            return 1
        end))
    end)

    it("parses Retry-After delta-seconds and http dates", function()
        assert.equal(2000, backoff.retry_after_ms("2", 100))
        assert.equal(2000, backoff.retry_after_ms(" \t2 \t", 100))
        assert.is_nil(backoff.retry_after_ms("", 0))
        assert.is_nil(backoff.retry_after_ms("   ", 0))
        assert.is_nil(backoff.retry_after_ms("soon", 0))

        local saved = _G.ngx
        _G.ngx = {
            parse_http_time = function(s)
                if s == "Sun, 06 Nov 1994 08:49:37 GMT" then
                    return 100
                end
                return nil
            end,
        }
        assert.equal(5000, backoff.retry_after_ms(
            "Sun, 06 Nov 1994 08:49:37 GMT", 95))
        assert.equal(5000, backoff.retry_after_ms(
            "  Sun, 06 Nov 1994 08:49:37 GMT\t ", 95))
        assert.equal(0, backoff.retry_after_ms(
            "Sun, 06 Nov 1994 08:49:37 GMT", 150))
        _G.ngx = saved
    end)

    it("seeds per-worker PRNG independently when worker pid changes", function()
        local saved = _G.ngx
        backoff._reset()

        local function sample_for_pid(pid)
            _G.ngx = {
                now = function() return 1700000000.123 end,
                worker = {
                    pid = function() return pid end,
                    id = function() return pid % 4 end,
                },
            }
            local out = {}
            for i = 1, 8 do
                local v = backoff.default_random()
                assert.is_true(v >= 0 and v < 1)
                out[i] = v
            end
            return out
        end

        local seq1 = sample_for_pid(1001)
        local seq2 = sample_for_pid(1002)
        local differ = false
        for i = 1, #seq1 do
            if seq1[i] ~= seq2[i] then
                differ = true
                break
            end
        end
        assert.is_true(differ)

        -- Default delay_ms works without an explicit random argument.
        local d = backoff.delay_ms(2, 25, 1000)
        assert.is_true(d >= 0 and d <= 50)

        backoff._reset()
        _G.ngx = saved
    end)
end)
