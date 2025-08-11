package net.banglalink.apihub;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.config.ConfigResource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

public class AvailablePartitionRoundRobin implements Partitioner {

    private static final Logger logger = LoggerFactory.getLogger(AvailablePartitionRoundRobin.class);


    private final ConcurrentMap<String, AtomicInteger> counters = new ConcurrentHashMap<>();
    private final Map<String, Integer> topicMinISR = new ConcurrentHashMap<>();
    private AdminClient adminClient;


    @Override
    public void configure(Map<String, ?> configs) {
        logger.info("AvailablePartitionRoundRobin initialized with config: {}", configs);
        Properties adminProps = new Properties();
        adminProps.putAll(configs);
        this.adminClient = AdminClient.create(adminProps);
    }

    private int getMinInSyncReplicas(String topic) {
        return topicMinISR.computeIfAbsent(topic, t -> {
            try {
                ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
                DescribeConfigsResult configsResult = adminClient.describeConfigs(Collections.singleton(resource));
                Config config = configsResult.all().get().get(resource);
                String minISRValue = config.get("min.insync.replicas").value();
                int isr = Integer.parseInt(minISRValue);
                logger.info("Fetched min.insync.replicas={} for topic '{}'", isr, topic);
                return isr;
            } catch (Exception e) {
                logger.warn("Failed to fetch min.insync.replicas for topic '{}', using default=1", topic, e);
                return 1;
            }
        });
    }


    @Override
    public int partition(String topic, Object key, byte[] keyBytes,
                         Object value, byte[] valueBytes,
                         Cluster cluster) {

        int minISR = getMinInSyncReplicas(topic);
        List<PartitionInfo> partitions = cluster.partitionsForTopic(topic);
        List<PartitionInfo> healthyPartitions = new ArrayList<>();

        for (PartitionInfo p : partitions) {
            if (p.leader() != null && p.inSyncReplicas().length >= minISR) {
                healthyPartitions.add(p);
            }
        }

        if (healthyPartitions.isEmpty()) {
            logger.warn("No healthy partitions available for topic '{}'. Falling back to all available partitions.", topic);
            healthyPartitions = partitions.stream()
                    .filter(p -> p.leader() != null)
                    .toList();
        }

        if (healthyPartitions.isEmpty()) {
            logger.error("No partitions with leader available for topic '{}'.", topic);
            return 0;  // fallback: avoid crashing
        }

        AtomicInteger counter = counters.computeIfAbsent(topic, k -> new AtomicInteger(0));
        int index = Math.abs(counter.getAndIncrement()) % healthyPartitions.size();
        int selectedPartition = healthyPartitions.get(index).partition();

        logger.debug("Message assigned to partition {} for topic '{}'. Key: {}", selectedPartition, topic, key);
        return selectedPartition;
    }

    @Override
    public void close() {
        logger.debug("AvailablePartitionRoundRobin closed.");
    }
}
