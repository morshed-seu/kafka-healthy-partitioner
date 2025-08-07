package net.banglalink.apihub;

import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.PartitionInfo;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

public class AvailablePartitionRoundRobin implements Partitioner {

    private final Map<String, AtomicInteger> topicCounter = new HashMap<>();

    @Override
    public int partition(String topic,
                         Object key,
                         byte[] keyBytes,
                         Object value,
                         byte[] valueBytes,
                         Cluster cluster) {

        List<PartitionInfo> availablePartitions = cluster.availablePartitionsForTopic(topic);

        if (availablePartitions.isEmpty()) {
            availablePartitions = cluster.partitionsForTopic(topic);
        }

        int count = availablePartitions.size();

        topicCounter.putIfAbsent(topic, new AtomicInteger(0));
        int index = topicCounter.get(topic).getAndIncrement();

        return availablePartitions.get(index % count).partition();
    }

    @Override
    public void close() {}

    @Override
    public void configure(Map<String, ?> configs) {}
}