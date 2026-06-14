package lilac.rpcframework.config.yaml.field;

public class VirtualThreadYamlConfig {
    private boolean enabled = false;

    void initialize() {
        // 默认关闭虚拟线程
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }
}
