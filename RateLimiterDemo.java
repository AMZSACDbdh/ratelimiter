import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class RateLimiterDemo {

    public static void main(String[] args) throws InterruptedException {
        RateLimitConfig config = new RateLimitConfig(5, 1);
        RateLimiter strategy = new SlidingWindowCounter();
        RateLimiterService rateLimiterService = new RateLimiterService(strategy, config);
        InternalService internalService = new InternalService(rateLimiterService);

        for (int i = 1; i <= 7; i++) {
            internalService.processRequest("user_123");
            Thread.sleep(150);
        }
    }
}

class InternalService {
    private final RateLimiterService rateLimiterService;
    private final KeyGenerator keyGenerator;

    public InternalService(RateLimiterService rateLimiterService) {
        this.rateLimiterService = rateLimiterService;
        this.keyGenerator = new KeyGenerator();
    }

    public void processRequest(String context) {
        String key = keyGenerator.generate(context);
        boolean allowed = rateLimiterService.allowRequest(key);
        System.out.println("Request for " + key + " -> " + (allowed ? "Allowed" : "Denied"));
    }
}

class KeyGenerator {
    public String generate(String context) {
        return context;
    }
}

class RateLimiterService {
    private final RateLimiter strategy;
    private final RateLimitConfig config;

    public RateLimiterService(RateLimiter strategy, RateLimitConfig config) {
        this.strategy = strategy;
        this.config = config;
    }

    public boolean allowRequest(String key) {
        return strategy.allow(key, config);
    }
}

class RateLimitConfig {
    int maxRequests;
    long timeWindowSeconds;

    public RateLimitConfig(int maxRequests, long timeWindowSeconds) {
        this.maxRequests = maxRequests;
        this.timeWindowSeconds = timeWindowSeconds;
    }
}

interface RateLimiter {
    boolean allow(String key, RateLimitConfig config);
}

class FixedWindowCounter implements RateLimiter {
    private final Map<String, Integer> counterMap = new ConcurrentHashMap<>();
    private final Map<String, Long> windowStartMap = new ConcurrentHashMap<>();

    @Override
    public synchronized boolean allow(String key, RateLimitConfig config) {
        long now = System.currentTimeMillis() / 1000;

        windowStartMap.putIfAbsent(key, now);
        counterMap.putIfAbsent(key, 0);

        long windowStart = windowStartMap.get(key);
        
        if (now - windowStart >= config.timeWindowSeconds) {
            windowStartMap.put(key, now);
            counterMap.put(key, 0);
        }

        int count = counterMap.get(key);
        if (count >= config.maxRequests) {
            return false;
        }

        counterMap.put(key, count + 1);
        return true;
    }
}

class SlidingWindowCounter implements RateLimiter {
    private final Map<String, List<Long>> timestampQueueMap = new ConcurrentHashMap<>();

    @Override
    public boolean allow(String key, RateLimitConfig config) {
        long now = System.currentTimeMillis();
        timestampQueueMap.putIfAbsent(key, new ArrayList<>());
        List<Long> queue = timestampQueueMap.get(key);

        synchronized (queue) {
            long windowStart = now - (config.timeWindowSeconds * 1000);

            queue.removeIf(timestamp -> timestamp <= windowStart);

            if (queue.size() >= config.maxRequests) {
                return false;
            }

            queue.add(now);
            return true;
        }
    }
}
