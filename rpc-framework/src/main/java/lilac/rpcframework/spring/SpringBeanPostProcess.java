package lilac.rpcframework.spring;

import lilac.rpcframework.annotations.RpcReference;
import lilac.rpcframework.annotations.RpcService;
import lilac.rpcframework.config.RpcServiceConfig;
import lilac.rpcframework.config.yaml.LoadRpcFrameworkYamlConfig;
import lilac.rpcframework.config.yaml.field.TopYamlConfig;
import lilac.rpcframework.extension.ExtensionLoader;
import lilac.rpcframework.factory.SingletonFactory;
import lilac.rpcframework.provider.ServiceProvider;
import lilac.rpcframework.proxy.RpcClientProxy;
import lilac.rpcframework.remote.transport.netty.client.NettyRpcClient;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.stereotype.Component;

import java.lang.reflect.Field;
import java.util.Objects;

@Slf4j
@Component
public class SpringBeanPostProcess implements BeanPostProcessor {

    private final ServiceProvider serviceProvider;
    private final NettyRpcClient nettyRpcClient;

    private static final TopYamlConfig yamlConfig = LoadRpcFrameworkYamlConfig.loadFromYaml();
    private static final String registryType = yamlConfig.getLilacRpc().getRegistry().getType();

    public SpringBeanPostProcess() {
        this.serviceProvider = Objects.requireNonNull(
                ExtensionLoader.getExtensionLoader(ServiceProvider.class)).getExtension(registryType);
        this.nettyRpcClient = SingletonFactory.getInstance(NettyRpcClient.class);
    }

    /**
     * spring初始化前 -> 将服务发布到注册中心
     * @param bean
     * @param beanName
     * @return
     * @throws BeansException
     */
    @Override
    public Object postProcessBeforeInitialization(Object bean, String beanName) throws BeansException {
        if (bean.getClass().isAnnotationPresent(RpcService.class)) {

            RpcService rpcService = bean.getClass().getAnnotation(RpcService.class);

            RpcServiceConfig rpcServiceConfig = RpcServiceConfig.builder()
                    .group(rpcService.group())
                    .version(rpcService.version())
                    .service(bean)
                    .build();


            if (rpcService.exposeName() != null && !rpcService.exposeName().isEmpty()) {
                // 在RpcService注解中指定了明确的注册名称
                rpcServiceConfig.setFullyExposeName(rpcService.exposeName());
            } else if (bean.getClass().getInterfaces().length > 0) {
                // 未在RpcService注解中指定明确的注册名称，则默认用实现的第一个接口名称
                rpcServiceConfig.setFullyExposeName(bean.getClass().getInterfaces()[0].getSimpleName());
            } else {
                // 既没有指定注册名称，也没有实现接口，就用提供服务的类名作为注册名称
                rpcServiceConfig.setFullyExposeName(bean.getClass().getSimpleName());
            }
            // 将服务端的ip发布到注册中心
            serviceProvider.publishService(rpcServiceConfig);
        }
        return bean;
    }

    /**
     * spring初始化后 -> 生成代理对象
     * @param bean
     * @param beanName
     * @return
     * @throws BeansException
     */
    @Override
    public Object postProcessAfterInitialization(Object bean, String beanName) throws BeansException {
        Field[] fields = bean.getClass().getDeclaredFields();
        for (Field field : fields) {
            boolean present = field.isAnnotationPresent(RpcReference.class);
            if (present) {
                RpcReference rpcReference = field.getAnnotation(RpcReference.class);
                RpcServiceConfig rpcServiceConfig = RpcServiceConfig.builder()
                        .group(rpcReference.group())
                        .version(rpcReference.version())
                        .build();

                if (rpcReference.exposeName() != null && !rpcReference.exposeName().isEmpty()) {
                    // @RpcReference指定了zk注册名称
                    rpcServiceConfig.setFullyExposeName(rpcReference.exposeName());
                } else {
                    // 没指定就用待调用服务的类名
                    rpcServiceConfig.setFullyExposeName(field.getName());
                }

                // 接口的代理用jdk，类的代理用cglib
                String proxyType = field.getType().isInterface() ? "jdk" : "cglib";
                RpcClientProxy rpcClientProxy = Objects.requireNonNull(
                        ExtensionLoader.getExtensionLoader(RpcClientProxy.class)).getExtension(proxyType);

                rpcClientProxy.setClient(nettyRpcClient, rpcServiceConfig);

                Object proxy = rpcClientProxy.getProxy(field.getType());
                field.setAccessible(true);
                try {
                    // 在客户端，用proxy类代替bean中字段的原始类
                    field.set(bean, proxy);
                } catch (IllegalAccessException e) {
                    log.error("init rpc proxy error: bean name = {}, field = {}, error message = {}",
                            beanName, field.getName(), e.getMessage());
                }
            }
        }
        return bean;
    }
}
