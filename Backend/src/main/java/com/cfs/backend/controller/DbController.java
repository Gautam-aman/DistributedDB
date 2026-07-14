package com.cfs.backend.controller;

import com.cfs.backend.model.PutRequest;
import com.cfs.backend.service.DatabaseService;
import lombok.RequiredArgsConstructor;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/db")
@RequiredArgsConstructor
public class DbController {
	private final DatabaseService databaseService;

	@PostMapping
	public String put(PutRequest putRequest) {
		databaseService.put(putRequest.getKey(), putRequest.getValue());
		return "Success";
	}

	@GetMapping("/{key}")
	public String get(@PathVariable String key) {
		return databaseService.get(key);
	}

	@DeleteMapping("/{key}")
	public String delete(@PathVariable String key) {
		databaseService.delete(key);
		return "Success";
	}

}
