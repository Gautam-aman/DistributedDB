package com.cfs.backend.config;

import java.nio.file.Path;

import com.cfs.backend.raft.RaftNode;
import com.cfs.backend.raft.RaftSettings;
import com.cfs.backend.transport.HttpTransport;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@EnableConfigurationProperties(RaftProperties.class)
public class RaftConfiguration {

	@Bean(destroyMethod = "close")
	public HttpTransport httpTransport(RaftProperties properties) {
		return new HttpTransport(properties.rpcTimeout());
	}

	@Bean(initMethod = "start", destroyMethod = "close")
	public RaftNode raftNode(RaftProperties properties, HttpTransport transport) {
		RaftSettings settings = new RaftSettings(
				properties.nodeId(),
				properties.peers(),
				Path.of(properties.dataDir()),
				properties.electionTimeoutMin(),
				properties.electionTimeoutMax(),
				properties.heartbeatInterval(),
				properties.snapshotThreshold(),
				properties.maxEntriesPerRequest());
		return new RaftNode(settings, transport);
	}
}
