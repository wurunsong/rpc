package lilac.rpcframework.consensus.statemachine;

import lilac.rpcframework.consensus.LogEntry;
import lilac.rpcframework.consensus.statemachine.Query;
import lombok.extern.slf4j.Slf4j;

import java.io.*;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * 服务注册状态机
 * 通过共识协议复制服务注册数据，替代外部注册中心
 * 
 * 命令格式：
 * - REGISTER: serviceName + ":" + address
 * - DEREGISTER: serviceName + ":" + address
 * 
 * 查询格式：
 * - queryType="lookup": 查找服务地址列表
 */
@Slf4j
public class ServiceRegistryStateMachine implements ConsensusStateMachine {

    /** 服务注册表：serviceName -> 地址列表 */
    private final Map<String, List<String>> serviceRegistry = new ConcurrentHashMap<>();

    @Override
    public void apply(LogEntry entry) {
        if (entry.getData() == null) return;

        try {
            RegistryCommand command = deserializeCommand(entry.getData());
            if (command == null) return;

            switch (command.getType()) {
                case REGISTER -> {
                    serviceRegistry.computeIfAbsent(command.getServiceName(),
                            k -> new CopyOnWriteArrayList<>());
                    List<String> addresses = serviceRegistry.get(command.getServiceName());
                    if (!addresses.contains(command.getAddress())) {
                        addresses.add(command.getAddress());
                    }
                    log.info("ServiceRegistryStateMachine: REGISTER {} -> {}", 
                            command.getServiceName(), command.getAddress());
                }
                case DEREGISTER -> {
                    List<String> addresses = serviceRegistry.get(command.getServiceName());
                    if (addresses != null) {
                        addresses.remove(command.getAddress());
                        if (addresses.isEmpty()) {
                            serviceRegistry.remove(command.getServiceName());
                        }
                    }
                    log.info("ServiceRegistryStateMachine: DEREGISTER {} -> {}", 
                            command.getServiceName(), command.getAddress());
                }
            }
        } catch (Exception e) {
            log.error("Failed to apply registry command: {}", e.getMessage());
        }
    }

    @Override
    public byte[] takeSnapshot() {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeInt(serviceRegistry.size());
            for (Map.Entry<String, List<String>> entry : serviceRegistry.entrySet()) {
                oos.writeUTF(entry.getKey());
                oos.writeInt(entry.getValue().size());
                for (String addr : entry.getValue()) {
                    oos.writeUTF(addr);
                }
            }
            return bos.toByteArray();
        } catch (IOException e) {
            log.error("Failed to take snapshot: {}", e.getMessage());
            return new byte[0];
        }
    }

    @Override
    public void restoreSnapshot(byte[] snapshot) {
        try (ByteArrayInputStream bis = new ByteArrayInputStream(snapshot);
             ObjectInputStream ois = new ObjectInputStream(bis)) {
            serviceRegistry.clear();
            int size = ois.readInt();
            for (int i = 0; i < size; i++) {
                String serviceName = ois.readUTF();
                int addrCount = ois.readInt();
                List<String> addresses = new CopyOnWriteArrayList<>();
                for (int j = 0; j < addrCount; j++) {
                    addresses.add(ois.readUTF());
                }
                serviceRegistry.put(serviceName, addresses);
            }
            log.info("ServiceRegistryStateMachine: restored snapshot with {} services", size);
        } catch (Exception e) {
            log.error("Failed to restore snapshot: {}", e.getMessage());
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T query(Query<T> query) {
        if ("lookup".equals(query.getQueryType())) {
            String serviceName = new String(query.getParameter());
            List<String> addresses = serviceRegistry.getOrDefault(serviceName, List.of());
            return (T) addresses;
        }
        return null;
    }

    /**
     * 查找服务地址列表
     */
    public List<String> lookup(String serviceName) {
        return serviceRegistry.getOrDefault(serviceName, List.of());
    }

    /**
     * 构建注册命令
     */
    public static byte[] buildRegisterCommand(String serviceName, String address) {
        return serializeCommand(new RegistryCommand(CommandType.REGISTER, serviceName, address));
    }

    /**
     * 构建注销命令
     */
    public static byte[] buildDeregisterCommand(String serviceName, String address) {
        return serializeCommand(new RegistryCommand(CommandType.DEREGISTER, serviceName, address));
    }

    // ---- 序列化 ----

    private RegistryCommand deserializeCommand(byte[] data) {
        try (ByteArrayInputStream bis = new ByteArrayInputStream(data);
             ObjectInputStream ois = new ObjectInputStream(bis)) {
            return (RegistryCommand) ois.readObject();
        } catch (Exception e) {
            // 如果不能反序列化为 RegistryCommand，可能是非注册命令
            return null;
        }
    }

    private static byte[] serializeCommand(RegistryCommand command) {
        try (ByteArrayOutputStream bos = new ByteArrayOutputStream();
             ObjectOutputStream oos = new ObjectOutputStream(bos)) {
            oos.writeObject(command);
            return bos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException("Failed to serialize command", e);
        }
    }

    // ---- 内部类 ----

    private enum CommandType { REGISTER, DEREGISTER }

    private record CommandTypeHolder() {}

    private static class RegistryCommand implements Serializable {
        private static final long serialVersionUID = 1L;
        private final CommandType type;
        private final String serviceName;
        private final String address;

        RegistryCommand(CommandType type, String serviceName, String address) {
            this.type = type;
            this.serviceName = serviceName;
            this.address = address;
        }

        public CommandType getType() { return type; }
        public String getServiceName() { return serviceName; }
        public String getAddress() { return address; }
    }
}