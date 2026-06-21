package lilac.rpcframework.config.yaml;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import lilac.rpcframework.config.yaml.field.TopYamlConfig;
import lilac.rpcframework.factory.SingletonFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

public class LoadRpcFrameworkYamlConfig {

    private static final Logger log = LoggerFactory.getLogger(LoadRpcFrameworkYamlConfig.class);
    private static volatile TopYamlConfig lilac = null;
    private static final String yamlName = "lilac-rpc.yaml";
    private static final String rootFilePath = "rpc-framework/src/main/resources/lilac-rpc.yaml";
    private static final String moduleFilePath = "src/main/resources/lilac-rpc.yaml";

    private LoadRpcFrameworkYamlConfig() {}

    // 加载 YAML 配置文件
    public static TopYamlConfig loadFromYaml() {

        if (lilac == null) {
            synchronized (LoadRpcFrameworkYamlConfig.class) {
                if (lilac == null) {
                    ObjectMapper objectMapper = new ObjectMapper(new YAMLFactory());
                    objectMapper.setPropertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE);

                    try (InputStream inputStream = openYamlInputStream()) {
                        if (inputStream == null) {
                            throw new IllegalStateException("Cannot find " + yamlName);
                        }
                        lilac = objectMapper.readValue(inputStream, TopYamlConfig.class);
                        lilac.initialize();
                        return lilac;
                    } catch (Exception e) {
                        // spring还没起来，log不起作用
                        System.err.println("loadFromYaml error: " + e.getMessage());
                        // 抛异常就返回默认初始化配置
                        lilac = SingletonFactory.getInstance(TopYamlConfig.class);
                        lilac.initialize();
                        return lilac;
                    }

                }
            }
        }
        return lilac;
    }

    private static InputStream openYamlInputStream() throws Exception {
        InputStream classpathStream = LoadRpcFrameworkYamlConfig.class.getClassLoader().getResourceAsStream(yamlName);
        if (classpathStream != null) {
            return classpathStream;
        }
        if (Files.exists(Path.of(rootFilePath))) {
            return new FileInputStream(rootFilePath);
        }
        if (Files.exists(Path.of(moduleFilePath))) {
            return new FileInputStream(moduleFilePath);
        }
        return null;
    }
}
