package com.cfs.backend.raft;

import java.util.List;

import lombok.Data;
import lombok.RequiredArgsConstructor;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

@Data
@ConfigurationProperties(prefix = "raft")
@Component
public class ClusterConfig {

	private String nodeId;
	private List<String> peers;

}
