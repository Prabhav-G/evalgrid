package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
@Transactional
class SchemaTests {

	@Autowired
	JdbcClient jdbc;

	@Test
	void newTaskIsImmediatelyLeasable() {
		long id = insertTask();
		assertThat(jdbc.sql("""
				select count(*) from tasks
				where id = ? and state = 'PENDING' and attempt = 0 and run_after <= now()
				""").param(id).query(Long.class).single()).isEqualTo(1);
	}

	@Test
	void databaseRefusesSecondResultForATask() {
		long id = insertTask();
		String insert = "insert into results (task_id, attempt) values (?, ?)";
		jdbc.sql(insert).params(id, 1).update();
		assertThatThrownBy(() -> jdbc.sql(insert).params(id, 2).update())
			.isInstanceOf(DuplicateKeyException.class);
	}

	private long insertTask() {
		UUID job = jdbc.sql("insert into jobs (idempotency_key, spec) values (?, '{}') returning id")
			.param(UUID.randomUUID().toString()).query(UUID.class).single();
		return jdbc.sql("insert into tasks (job_id, item_index, payload) values (?, 0, '{}') returning id")
			.param(job).query(Long.class).single();
	}

}
