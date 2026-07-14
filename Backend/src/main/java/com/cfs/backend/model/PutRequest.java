package com.cfs.backend.model;

import lombok.Data;

@Data
public class PutRequest {
	private String key;
	private String value;
}
