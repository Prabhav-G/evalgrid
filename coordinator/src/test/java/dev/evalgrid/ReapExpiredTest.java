package dev.evalgrid;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;

@Import(TestcontainersConfiguration.class)
@SpringBootTest
class ReapExpiredTest {

	@Autowired
	TaskStore store;

	@Autowired
	JdbcClient jdbc;

	Fixtures fixtures;

	@BeforeEach
	void setUp() {
		fixtures = new Fixtures(jdbc);
		fixtures.clear();
	}

	@Test
	void anExpiredTaskIsRetriedAndTheFrozenWorkerIsRejected() {
		fixtures.insertJob(1);
		LeasedTask frozen = store.lease("w1", 1).getFirst();
		fixtures.expireLease(frozen.id());

		assertThat(store.reapExpired(500)).isEqualTo(1);

		assertThat(fixtures.count("tasks where state = 'PENDING' and run_after > now()")).isEqualTo(1);
		assertThat(store.complete(frozen.id(), frozen.attempt(), new TaskResult("late", 1.0, 5)))
			.isEqualTo(CompleteOutcome.STALE);
		fixtures.skipBackoff();
		assertThat(store.lease("w2", 1).getFirst().attempt()).isEqualTo(2);
	}

	@Test
	void liveLeasesAreLeftAlone() {
		fixtures.insertJob(1);
		store.lease("w1", 1);

		assertThat(store.reapExpired(500)).isZero();
	}

	@Test
	void aTaskThatKeepsExpiringDies() {
		fixtures.insertJob(1);
		long id = 0;
		for (int attempt = 1; attempt <= 4; attempt++) {
			id = store.lease("w1", 1).getFirst().id();
			fixtures.expireLease(id);
			store.reapExpired(500);
			fixtures.skipBackoff();
		}

		assertThat(fixtures.taskState(id)).isEqualTo("DEAD");
	}

}
