package ua.edu.transfer.history.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;

import java.util.Collection;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Кеш - оптимізація, а не джерело істини: збій Redis не має перетворюватись на помилку запиту.
 * Читання при збої = промах (дані беруться з БД), запис і видалення при збої лише логуються.
 * Та сама обгортка, що й в account-service (спільної бібліотеки між сервісами немає свідомо).
 */
public class ResilientCacheManager implements CacheManager {

    private static final Logger log = LoggerFactory.getLogger(ResilientCacheManager.class);

    private final CacheManager delegate;
    private final ConcurrentMap<String, Cache> caches = new ConcurrentHashMap<>();

    public ResilientCacheManager(CacheManager delegate) {
        this.delegate = delegate;
    }

    @Override
    public Cache getCache(String name) {
        return caches.computeIfAbsent(name, n -> {
            Cache target = delegate.getCache(n);
            return target == null ? null : new ResilientCache(target);
        });
    }

    @Override
    public Collection<String> getCacheNames() {
        return delegate.getCacheNames();
    }

    static final class ResilientCache implements Cache {

        private final Cache target;

        ResilientCache(Cache target) {
            this.target = target;
        }

        @Override
        public String getName() {
            return target.getName();
        }

        @Override
        public Object getNativeCache() {
            return target.getNativeCache();
        }

        @Override
        public ValueWrapper get(Object key) {
            try {
                return target.get(key);
            } catch (RuntimeException e) {
                warn("get", key, e);
                return null;
            }
        }

        @Override
        public <T> T get(Object key, Class<T> type) {
            try {
                return target.get(key, type);
            } catch (RuntimeException e) {
                warn("get", key, e);
                return null;
            }
        }

        @Override
        public <T> T get(Object key, Callable<T> valueLoader) {
            ValueWrapper cached = get(key);
            if (cached != null) {
                @SuppressWarnings("unchecked") T value = (T) cached.get();
                return value;
            }
            try {
                T value = valueLoader.call();
                put(key, value);
                return value;
            } catch (Exception e) {
                throw new ValueRetrievalException(key, valueLoader, e);
            }
        }

        @Override
        public void put(Object key, Object value) {
            try {
                target.put(key, value);
            } catch (RuntimeException e) {
                warn("put", key, e);
            }
        }

        @Override
        public void evict(Object key) {
            try {
                target.evict(key);
            } catch (RuntimeException e) {
                warn("evict", key, e); // запис застаріє сам за TTL
            }
        }

        @Override
        public boolean evictIfPresent(Object key) {
            try {
                return target.evictIfPresent(key);
            } catch (RuntimeException e) {
                warn("evict", key, e);
                return false;
            }
        }

        @Override
        public void clear() {
            try {
                target.clear();
            } catch (RuntimeException e) {
                warn("clear", "*", e);
            }
        }

        private void warn(String operation, Object key, RuntimeException e) {
            log.warn("Cache '{}' {} failed for key {}, falling back to the database: {}",
                    target.getName(), operation, key, e.toString());
        }
    }
}
