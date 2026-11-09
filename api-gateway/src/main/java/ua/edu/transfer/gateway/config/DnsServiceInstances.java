package ua.edu.transfer.gateway.config;

import org.springframework.cloud.client.DefaultServiceInstance;
import org.springframework.cloud.client.ServiceInstance;
import org.springframework.cloud.loadbalancer.annotation.LoadBalancerClients;
import org.springframework.cloud.loadbalancer.core.ServiceInstanceListSupplier;
import org.springframework.cloud.loadbalancer.support.LoadBalancerClientFactory;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import reactor.core.publisher.Flux;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.List;

/**
 * Instances of an lb://&lt;id&gt; route. With gateway.lb.hosts.&lt;id&gt;=host:port the instances are every address the host name
 * resolves to: Docker's DNS returns one address per replica of a compose service, so any number of replicas
 * (docker-compose.scale.yml) is balanced without listing them. Without that property the static list of
 * spring.cloud.discovery.client.simple.instances.&lt;id&gt; applies. Plain http:// routes (the default) never get here.
 * <p>
 * Names are resolved per request through the JVM cache; a short networkaddress TTL (sun.net.inetaddr.ttl in the scale
 * overlay) lets a stopped replica drop out within seconds.
 */
@Configuration(proxyBeanMethods = false)
@LoadBalancerClients(defaultConfiguration = DnsServiceInstances.PerService.class)
public class DnsServiceInstances {

    static class PerService {

        @Bean
        ServiceInstanceListSupplier serviceInstanceListSupplier(ConfigurableApplicationContext context, Environment env) {
            String serviceId = env.getProperty(LoadBalancerClientFactory.PROPERTY_NAME);
            String hostPort = env.getProperty("gateway.lb.hosts." + serviceId);
            if (hostPort == null || hostPort.isBlank()) {
                return ServiceInstanceListSupplier.builder().withDiscoveryClient().build(context);
            }
            return new DnsSupplier(serviceId, hostPort);
        }
    }

    static final class DnsSupplier implements ServiceInstanceListSupplier {

        private final String serviceId;
        private final String host;
        private final int port;

        DnsSupplier(String serviceId, String hostPort) {
            int colon = hostPort.lastIndexOf(':');
            if (colon < 0) {
                throw new IllegalArgumentException("gateway.lb.hosts." + serviceId + " must be host:port, got " + hostPort);
            }
            this.serviceId = serviceId;
            this.host = hostPort.substring(0, colon);
            this.port = Integer.parseInt(hostPort.substring(colon + 1));
        }

        @Override
        public String getServiceId() {
            return serviceId;
        }

        @Override
        public Flux<List<ServiceInstance>> get() {
            return Flux.defer(() -> Flux.just(resolve()));
        }

        List<ServiceInstance> resolve() {
            try {
                return Arrays.stream(InetAddress.getAllByName(host))
                        .map(address -> (ServiceInstance) new DefaultServiceInstance(
                                serviceId + "-" + address.getHostAddress(), serviceId, address.getHostAddress(), port, false))
                        .toList();
            } catch (UnknownHostException exception) {
                return List.of(); // no replica is up: the route answers 503 through its circuit breaker fallback
            }
        }
    }
}
