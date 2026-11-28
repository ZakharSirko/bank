package ua.edu.transfer.account.sharding;

import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.springframework.aop.support.StaticMethodMatcherPointcut;

import java.lang.annotation.Annotation;
import java.lang.reflect.Method;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Routes a call of a method with a {@link ShardKey} parameter to that account's shard. Ordered before the transaction
 * and cache interceptors, so the transaction starts on the right shard.
 */
final class ShardKeyInterceptor implements MethodInterceptor {

    static final StaticMethodMatcherPointcut POINTCUT = new StaticMethodMatcherPointcut() {
        @Override
        public boolean matches(Method method, Class<?> targetClass) {
            return keyIndex(method) >= 0;
        }
    };

    private static final Map<Method, Integer> KEY_INDEX = new ConcurrentHashMap<>();

    private final Shards shards;

    ShardKeyInterceptor(Shards shards) {
        this.shards = shards;
    }

    @Override
    public Object invoke(MethodInvocation invocation) throws Throwable {
        int index = keyIndex(invocation.getMethod());
        Object key = index < 0 ? null : invocation.getArguments()[index];
        if (!(key instanceof UUID accountId) || !shards.enabled()) {
            return invocation.proceed();
        }
        try {
            return shards.call(shards.of(accountId), () -> {
                try {
                    return invocation.proceed();
                } catch (RuntimeException | Error exception) {
                    throw exception;
                } catch (Throwable checked) {
                    throw new CheckedWrapper(checked);
                }
            });
        } catch (CheckedWrapper wrapper) {
            throw wrapper.getCause();
        }
    }

    private static int keyIndex(Method method) {
        return KEY_INDEX.computeIfAbsent(method, candidate -> {
            Annotation[][] annotations = candidate.getParameterAnnotations();
            for (int index = 0; index < annotations.length; index++) {
                for (Annotation annotation : annotations[index]) {
                    if (annotation instanceof ShardKey && candidate.getParameterTypes()[index] == UUID.class) {
                        return index;
                    }
                }
            }
            return -1;
        });
    }

    private static final class CheckedWrapper extends RuntimeException {
        CheckedWrapper(Throwable cause) {
            super(cause);
        }
    }
}
