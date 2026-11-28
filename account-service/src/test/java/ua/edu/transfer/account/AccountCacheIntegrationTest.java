
package ua.edu.transfer.account;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import ua.edu.transfer.account.domain.Account;
import ua.edu.transfer.account.domain.AccountStatus;
import ua.edu.transfer.account.domain.CurrencyCode;
import ua.edu.transfer.account.dto.UpdateAccountRequest;
import ua.edu.transfer.account.repository.AccountRepository;
import ua.edu.transfer.account.service.AccountService;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@SpringBootTest(properties = "app.kafka.saga-listener.enabled=false")
@Testcontainers
class AccountCacheIntegrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static final GenericContainer<?> redis =
            new GenericContainer<>(
                    DockerImageName.parse("redis:7-alpine"))
                    .withExposedPorts(6379);

    @DynamicPropertySource
    static void redisProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.data.redis.host", redis::getHost);
        registry.add(
                "spring.data.redis.port",
                () -> redis.getMappedPort(6379)
        );
        registry.add("spring.cache.type", () -> "redis");
    }

    @Autowired
    private AccountService service;

    @SpyBean
    private AccountRepository repository;

    @Autowired
    private CacheManager cacheManager;

    private Cache accountsCache;

    @BeforeEach
    void setUp() {
        accountsCache = cacheManager.getCache("accounts");

        assertNotNull(
                accountsCache,
                "Cache 'accounts' must be configured"
        );

        // Remove cached values and database records.
        accountsCache.clear();
        repository.deleteAll();

        // Ignore setup interactions in Mockito verifications.
        clearInvocations(repository);
    }

    private Account createAccount() {
        String accountNumber = "UA" +
                ThreadLocalRandom.current()
                        .ints(27, 0, 10)
                        .collect(
                                StringBuilder::new,
                                StringBuilder::append,
                                StringBuilder::append
                        );

        Account account = Account.open(
                UUID.randomUUID(),
                accountNumber,
                CurrencyCode.UAH,
                "Main",
                null
        );

        return repository.save(account);
    }

    @Test
    void firstReadLoadsAccountIntoRedis() {
        Account saved = createAccount();

        assertNull(accountsCache.get(saved.getId()));

        Account result = service.get(saved.getId());

        assertNotNull(result);
        assertEquals(saved.getId(), result.getId());

        Cache.ValueWrapper cached =
                accountsCache.get(saved.getId());

        assertNotNull(
                cached,
                "Account should be cached after first read"
        );

        assertInstanceOf(Account.class, cached.get());

        Account cachedAccount = (Account) cached.get();

        assertEquals(saved.getId(), cachedAccount.getId());
        assertEquals(saved.getName(), cachedAccount.getName());
    }

    @Test
    void secondReadUsesCacheWithoutAnotherRepositoryLookup() {
        Account saved = createAccount();

        Account first = service.get(saved.getId());
        Account second = service.get(saved.getId());

        assertEquals(first.getId(), second.getId());
        assertEquals(first.getName(), second.getName());

        // The database repository should be queried only once.
        verify(repository, times(1))
                .findById(saved.getId());

        assertNotNull(accountsCache.get(saved.getId()));
    }

    @Test
    void cacheCanDeserializeAccountOnSubsequentRead() {
        Account saved = createAccount();

        service.get(saved.getId());

        // Read the cached value again through Spring Cache.
        Cache.ValueWrapper wrapper =
                accountsCache.get(saved.getId());

        assertNotNull(wrapper);

        Account cachedAccount =
                assertInstanceOf(Account.class, wrapper.get());

        assertEquals(saved.getId(), cachedAccount.getId());
        assertEquals(saved.getName(), cachedAccount.getName());
        assertEquals(saved.getCurrency(), cachedAccount.getCurrency());
    }

    @Test
    void updateRefreshesCachedAccount() {
        Account saved = createAccount();

        service.get(saved.getId());

        service.update(
                saved.getId(),
                new UpdateAccountRequest("Updated account", null)
        );

        Cache.ValueWrapper wrapper =
                accountsCache.get(saved.getId());

        assertNotNull(wrapper);

        Account cachedAccount =
                assertInstanceOf(Account.class, wrapper.get());

        assertEquals("Updated account", cachedAccount.getName());
    }

    @Test
    void changingStatusRefreshesCachedAccount() {
        Account saved = createAccount();

        service.get(saved.getId());

        service.changeStatus(
                saved.getId(),
                AccountStatus.BLOCKED
        );

        Cache.ValueWrapper wrapper =
                accountsCache.get(saved.getId());

        assertNotNull(wrapper);

        Account cachedAccount =
                assertInstanceOf(Account.class, wrapper.get());

        assertEquals(
                AccountStatus.BLOCKED,
                cachedAccount.getStatus()
        );
    }

    @Test
    void closingAccountEvictsCacheAndNextReadReloadsIt() {
        Account saved = createAccount();

        service.get(saved.getId());

        assertNotNull(accountsCache.get(saved.getId()));

        service.close(saved.getId());

        assertNull(
                accountsCache.get(saved.getId()),
                "Closed account should be evicted from cache"
        );

        Account reloaded = service.get(saved.getId());

        assertEquals(saved.getId(), reloaded.getId());
        assertEquals(AccountStatus.CLOSED, reloaded.getStatus());

        assertNotNull(
                accountsCache.get(saved.getId()),
                "The next read should cache the reloaded account"
        );
    }

    @Test
    void differentAccountsHaveIndependentCacheEntries() {
        Account firstAccount = createAccount();
        Account secondAccount = createAccount();

        service.get(firstAccount.getId());
        service.get(secondAccount.getId());

        assertNotNull(accountsCache.get(firstAccount.getId()));
        assertNotNull(accountsCache.get(secondAccount.getId()));

        assertNotEquals(
                firstAccount.getId(),
                secondAccount.getId()
        );
    }


}
