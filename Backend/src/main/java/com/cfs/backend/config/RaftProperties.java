package com.cfs.backend.config;

import java.time.Duration;
import java.util.List;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Node configuration, set per node in application-node1/2/3.yml.
 *
 * @param nodeId this node's base URL as the other nodes reach it; also used as the
 *               leader address that followers redirect clients to
 */
@ConfigurationProperties("raft")
public record RaftProperties(
		@DefaultValue("http://localhost:8080") String nodeId,
		@DefaultValue List<String> peers,
		@DefaultValue("data/raft") String dataDir,
		@DefaultValue("300ms") Duration electionTimeoutMin,
		@DefaultValue("600ms") Duration electionTimeoutMax,
		@DefaultValue("75ms") Duration heartbeatInterval,
		@DefaultValue("200ms") Duration rpcTimeout,
		@DefaultValue("3s") Duration writeTimeout,
		@DefaultValue("100") int snapshotThreshold,
		@DefaultValue("100") int maxEntriesPerRequest) {
}
