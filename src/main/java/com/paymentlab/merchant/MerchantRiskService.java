package com.paymentlab.merchant;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.binder.cache.CaffeineCacheMetrics;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * Module 3: Caffeine caching over the repeated merchant-risk read.
 *
 * The timer "merchant.risk.db.lookup" wraps ONLY the real DB call, so its count
 * equals the number of lookups that actually hit Postgres. With the cache on and
 * a small hot set of merchants, that count stays far below the number of events
 * processed -> the measurable win. Cache hit/miss is also bound to Micrometer
 * (cache.gets{result=hit|miss}) via CaffeineCacheMetrics.
 *
 * app.cache.merchant-risk.enabled=false bypasses the cache so we can measure the
 * uncached baseline against the same load.
 */
@Service
public class MerchantRiskService {

    private final MerchantRiskDao dao;
    private final boolean cacheEnabled;
    private final Cache<String, Integer> cache;
    private final Timer dbLookupTimer;

    public MerchantRiskService(
            MerchantRiskDao dao,
            MeterRegistry registry,
            @Value("${app.cache.merchant-risk.enabled:true}") boolean cacheEnabled,
            @Value("${app.cache.merchant-risk.max-size:10000}") long maxSize) {
        this.dao = dao;
        this.cacheEnabled = cacheEnabled;
        this.cache = Caffeine.newBuilder()
                .maximumSize(maxSize)
                .expireAfterWrite(Duration.ofMinutes(10))
                .recordStats()
                .build();
        this.dbLookupTimer = Timer.builder("merchant.risk.db.lookup")
                .description("Merchant risk lookups that actually hit Postgres")
                .register(registry);
        CaffeineCacheMetrics.monitor(registry, cache, "merchantRisk");
    }

    public int getRiskScore(String merchantCode) {
        if (!cacheEnabled) {
            return loadFromDb(merchantCode);
        }
        // get(key, loader) runs the loader only on a miss, atomically per key.
        return cache.get(merchantCode, this::loadFromDb);
    }

    private int loadFromDb(String merchantCode) {
        Integer r = dbLookupTimer.record(() -> dao.findRiskScore(merchantCode));
        return r == null ? -1 : r;
    }

    public boolean isCacheEnabled() {
        return cacheEnabled;
    }
}
