package ua.edu.transfer.account.sharding;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * The account id that picks the shard of a bean method call (with sharding on): the call, including the transaction and
 * cache interceptors of the method, runs against that account's shard. Ignored without sharding.
 */
@Target(ElementType.PARAMETER)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface ShardKey {
}
