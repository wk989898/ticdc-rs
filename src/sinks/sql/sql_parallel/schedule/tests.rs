    use super::*;
    fn add(g: &mut Graph, ts: u64, rows: usize, deps: &[u64]) {
        g.add(ts, 1, "one".into(), rows, deps.iter().copied().collect())
            .unwrap();
    }
    #[test]
    fn a_dependency_chain_enters_one_cache_before_its_predecessors_commit() {
        let mut g = Graph::new(2, 4);
        add(&mut g, 10, 1, &[]);
        add(&mut g, 20, 1, &[10]);
        add(&mut g, 30, 1, &[20]);
        g.assign().unwrap();
        let out = g.flushes(1 << 20);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].commits, [10, 20, 30]);
        assert_eq!(g.lanes[out[0].writer as usize].cache, 1);
        assert_eq!(g.through(100), 9);
        g.finish(&out[0].commits, out[0].writer);
        assert_eq!(g.through(100), 100);
    }
    #[test]
    fn a_cross_cache_join_waits_for_all_dependencies_even_after_one_is_removed() {
        let mut g = Graph::new(2, 4);
        add(&mut g, 10, 1, &[]);
        add(&mut g, 20, 1, &[]);
        add(&mut g, 30, 1, &[10, 20]);
        add(&mut g, 40, 1, &[30]);
        g.assign().unwrap();
        let jobs = g.flushes(1 << 20);
        assert_eq!(jobs.len(), 2);
        assert_eq!(g.nodes[&30].writer, None);
        g.finish(&jobs[0].commits, jobs[0].writer);
        g.assign().unwrap();
        assert_eq!(g.nodes[&30].writer, None);
        g.finish(&jobs[1].commits, jobs[1].writer);
        g.assign().unwrap();
        let out = g.flushes(1 << 20);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].commits, [30, 40]);
    }
    #[test]
    fn native_wait_empty_allows_size_plus_one_and_requires_a_complete_drain() {
        let mut lane = Lane {
            target: "one".into(),
            cache: 0,
            queue: VecDeque::new(),
            buffered: VecDeque::new(),
            blocked: false,
            busy: false,
        };
        for n in 0..1025 {
            assert!(lane.push(n));
        }
        assert!(!lane.push(1025));
        lane.queue.pop_front();
        assert!(!lane.push(1026));
        lane.queue.clear();
        assert!(lane.push(1027));
        assert!(!lane.blocked);
    }
    #[test]
    fn native_receiver_event_cap_and_whole_event_row_cap_are_distinct() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/sql-writer-cache-native.json"
        ))
        .unwrap();
        let mut g = Graph::new(2, fixture["max_rows"].as_u64().unwrap() as usize);
        for (i, rows) in fixture["sizes"].as_array().unwrap().iter().enumerate() {
            let deps = if i == 0 {
                Vec::new()
            } else {
                vec![i as u64 * 10]
            };
            add(
                &mut g,
                (i as u64 + 1) * 10,
                rows.as_u64().unwrap() as usize,
                &deps,
            );
        }
        g.assign().unwrap();
        let mut actual = Vec::new();
        loop {
            let jobs = g.flushes(1 << 20);
            if jobs.is_empty() {
                break;
            }
            assert_eq!(jobs.len(), 1);
            let job = &jobs[0];
            actual.push(job.commits.clone());
            g.finish(&job.commits, job.writer);
        }
        let expected = fixture["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|group| {
                group
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|id| (id.as_u64().unwrap() + 1) * 10)
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
    }
    #[test]
    fn assignments_match_native_nodes_before_and_after_partial_dependency_removal() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/sql-cache-affinity-native.json"
        ))
        .unwrap();
        for case in cases {
            let mut g = Graph::new(2, 256);
            for (op, expected) in case["actions"]
                .as_array()
                .unwrap()
                .iter()
                .zip(case["snapshots"].as_array().unwrap())
            {
                let ts = op["id"].as_u64().unwrap();
                if op["kind"] == "add" {
                    let deps = op["deps"].as_array().map_or(Vec::new(), |list| {
                        list.iter().map(|id| id.as_u64().unwrap()).collect()
                    });
                    add(&mut g, ts, 1, &deps);
                } else {
                    g.finish(&[ts], g.nodes[&ts].writer.unwrap());
                }
                g.assign().unwrap();
                for (id, expected) in expected.as_object().unwrap() {
                    let assigned = g.nodes[&id.parse::<u64>().unwrap()]
                        .writer
                        .map_or(-2, |w| g.lanes[w as usize].cache as i64);
                    assert_eq!(assigned, expected.as_i64().unwrap(), "operation {op}");
                }
            }
        }
    }
    #[test]
    fn a_full_affinity_cache_waits_for_dependency_notification_after_drain() {
        let mut g = Graph::new(2, 256);
        for ts in 1..=1025 {
            let deps = if ts == 1 { Vec::new() } else { vec![ts - 1] };
            add(&mut g, ts, 1, &deps);
        }
        g.assign().unwrap();
        add(&mut g, 1026, 1, &[1025]);
        g.assign().unwrap();
        assert_eq!(g.nodes[&1026].writer, None);
        let writer = g.nodes[&1025].writer.unwrap();
        g.lanes[writer as usize].queue.clear();
        g.assign().unwrap();
        assert_eq!(g.nodes[&1026].writer, None);
        g.finish(&[1025], writer);
        g.assign().unwrap();
        assert_eq!(g.lanes[g.nodes[&1026].writer.unwrap() as usize].cache, 0);
    }
    #[test]
    fn full_cache_notifications_and_retry_attempts_match_native_nodes() {
        let cases: Vec<serde_json::Value> = serde_json::from_str(include_str!(
            "../../../../../tests/fixtures/sql-cache-backpressure-native.json"
        ))
        .unwrap();
        for case in cases {
            let mut g = Graph::new(2, 256);
            for (op, expected) in case["actions"]
                .as_array()
                .unwrap()
                .iter()
                .zip(case["snapshots"].as_array().unwrap())
            {
                let kind = op["kind"].as_str().unwrap();
                let id = op["id"].as_u64().unwrap_or(0);
                match kind {
                    "add" => {
                        let deps = op["deps"].as_array().map_or(Vec::new(), |list| {
                            list.iter().map(|v| v.as_u64().unwrap()).collect()
                        });
                        add(&mut g, id, 1, &deps);
                    }
                    "chain" | "independent" => {
                        for i in 0..op["count"].as_u64().unwrap() {
                            let deps = if kind == "chain" && i > 0 {
                                vec![id + i - 1]
                            } else {
                                Vec::new()
                            };
                            add(&mut g, id + i, 1, &deps);
                        }
                    }
                    "finish" => g.finish(&[id], g.nodes[&id].writer.unwrap()),
                    "drain" => {
                        let lane = g
                            .lanes
                            .iter_mut()
                            .find(|l| l.cache as u64 == op["cache"].as_u64().unwrap_or(0))
                            .unwrap();
                        for _ in 0..op["count"].as_u64().unwrap() {
                            assert!(lane.queue.pop_front().is_some());
                        }
                    }
                    "notify" => {
                        if let Some(id) = g.notifications.pop_front() {
                            if g.resolve(id).unwrap() {
                                g.notifications.push_back(id);
                            }
                        }
                    }
                    _ => panic!("unknown native action {op}"),
                }
                for (id, expected) in expected["assigned"].as_object().unwrap() {
                    let assigned = g.nodes[&id.parse::<u64>().unwrap()]
                        .writer
                        .map_or(-2, |w| g.lanes[w as usize].cache as i64);
                    assert_eq!(
                        assigned,
                        expected.as_i64().unwrap(),
                        "{}: {op}",
                        case["name"]
                    );
                }
                for (id, expected) in expected["attempts"].as_object().unwrap() {
                    let actual = g
                        .attempts
                        .get(&id.parse::<u64>().unwrap())
                        .cloned()
                        .unwrap_or_default();
                    let expected = expected
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|v| v.as_u64().unwrap() as usize)
                        .collect::<Vec<_>>();
                    assert_eq!(actual, expected, "{}: {op}", case["name"]);
                }
                for (cache, expected) in expected["queues"].as_array().unwrap().iter().enumerate() {
                    let length = g
                        .lanes
                        .iter()
                        .find(|l| l.cache == cache)
                        .map_or(0, |l| l.queue.len());
                    assert_eq!(
                        length as u64,
                        expected.as_u64().unwrap(),
                        "{}: {op}",
                        case["name"]
                    );
                }
                assert_eq!(
                    g.notifications.len() as u64,
                    expected["notifications"].as_u64().unwrap(),
                    "{}: {op}",
                    case["name"]
                );
                assert_eq!(
                    g.next["one"] as u64,
                    expected["next"].as_u64().unwrap() % 2,
                    "{}: {op}",
                    case["name"]
                );
            }
        }
    }
    #[test]
    fn cache_affinity_never_combines_different_executing_captures() {
        let mut g = Graph::new(1, 8);
        add(&mut g, 10, 1, &[]);
        g.add(20, 2, "two".into(), 1, [10].into()).unwrap();
        g.assign().unwrap();
        let jobs = g.flushes(1 << 20);
        assert_eq!(jobs.len(), 1);
        assert_eq!(g.nodes[&20].writer, None);
        g.finish(&jobs[0].commits, jobs[0].writer);
        g.assign().unwrap();
        let jobs = g.flushes(1 << 20);
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].target, "two");
    }
