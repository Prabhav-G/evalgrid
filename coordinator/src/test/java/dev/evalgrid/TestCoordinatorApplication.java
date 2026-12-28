package dev.evalgrid;

import org.springframework.boot.SpringApplication;

public class TestCoordinatorApplication {

	public static void main(String[] args) {
		SpringApplication.from(CoordinatorApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
