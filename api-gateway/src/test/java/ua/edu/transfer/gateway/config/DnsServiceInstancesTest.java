package ua.edu.transfer.gateway.config;

import org.junit.jupiter.api.Test;
import org.springframework.cloud.client.ServiceInstance;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DnsServiceInstancesTest {

    @Test
    void everyResolvedAddressIsAnInstanceOnTheConfiguredPort() {
        List<ServiceInstance> instances = new DnsServiceInstances.DnsSupplier("transfer", "localhost:8083").get().blockFirst();

        assertThat(instances).isNotEmpty().allSatisfy(instance -> {
            assertThat(instance.getServiceId()).isEqualTo("transfer");
            assertThat(instance.getPort()).isEqualTo(8083);
            assertThat(instance.getUri().getScheme()).isEqualTo("http");
        });
    }

    @Test
    void unknownHost_givesNoInstances() {
        assertThat(new DnsServiceInstances.DnsSupplier("transfer", "no-such-host.invalid:8080").get().blockFirst()).isEmpty();
    }

    @Test
    void hostWithoutPort_isRejected() {
        assertThatThrownBy(() -> new DnsServiceInstances.DnsSupplier("transfer", "transfer-service"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
