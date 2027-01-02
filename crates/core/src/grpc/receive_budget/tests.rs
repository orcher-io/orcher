use super::*;
use std::time::Duration;

const MIB: usize = 1024 * 1024;

fn budget(general: usize, answers: usize, relays: usize) -> Arc<ReceiveBudget> {
    ReceiveBudget::new(Sizes {
        general,
        answers,
        relays,
        held_back: (general + answers + relays) / 4,
    })
}

fn org(n: u128) -> Option<Uuid> {
    Some(Uuid::from_u128(n))
}

async fn now(
    budget: &Arc<ReceiveBudget>,
    part: Part,
    o: Option<Uuid>,
    bytes: usize,
) -> Option<Reservation> {
    tokio::time::timeout(
        Duration::from_millis(50),
        budget.reserve(part, o, bytes, Wait::Stream),
    )
    .await
    .ok()
    .map(|r| r.expect("a stream is never refused"))
}

#[tokio::test]
async fn one_organization_holds_at_most_half_of_a_part() {
    let b = budget(100 * MIB, 10 * MIB, 10 * MIB);
    let first = now(&b, Part::General, org(1), 40 * MIB)
        .await
        .expect("room");
    assert!(now(&b, Part::General, org(1), 20 * MIB).await.is_none());
    // Another organization still gets in.
    let other = now(&b, Part::General, org(2), 40 * MIB)
        .await
        .expect("room");
    drop(first);
    assert_eq!(b.held(Part::General, org(1)), (40 * MIB, 0));
    drop(other);
    assert_eq!(b.held(Part::General, None), (0, 0));
}

#[tokio::test]
async fn a_message_larger_than_the_part_goes_alone() {
    let b = budget(10 * MIB, 10 * MIB, 10 * MIB);
    let huge = now(&b, Part::General, org(1), 40 * MIB)
        .await
        .expect("alone");
    assert!(now(&b, Part::General, org(2), MIB).await.is_none());
    drop(huge);
    assert!(now(&b, Part::General, org(2), MIB).await.is_some());
}

#[tokio::test]
async fn tiny_messages_are_counted_but_never_wait() {
    let b = budget(MIB, MIB, MIB);
    let _full = now(&b, Part::General, org(1), MIB).await.expect("room");
    let tiny = TINY * MEMORY_PER_BYTE;
    let small = now(&b, Part::General, org(1), tiny).await.expect("tiny");
    assert_eq!(b.held(Part::General, org(1)).1, MIB + tiny);
    drop(small);
}

#[tokio::test]
async fn small_messages_skip_the_wait_only_within_their_organizations_half() {
    let b = budget(2 * MIB, MIB, MIB);
    let small = SMALL * MEMORY_PER_BYTE;
    let mut held = Vec::new();
    // Let in without asking while the organization is within its half...
    while b.held(Part::General, org(1)).1 + small <= MIB {
        held.push(now(&b, Part::General, org(1), small).await.expect("small"));
    }
    assert_eq!(b.waiting(Part::General), 0);
    // ...and past it they ask like any other, and wait.
    assert!(now(&b, Part::General, org(1), small).await.is_none());
    assert!(b.held(Part::General, org(1)).1 <= MIB);
    // Another organization's larger message still gets in.
    let other = now(&b, Part::General, org(2), MIB).await.expect("room");
    // A tiny one of the first always does.
    let tiny = now(&b, Part::General, org(1), TINY * MEMORY_PER_BYTE).await;
    assert!(tiny.is_some());
    drop((held, other, tiny));
    assert_eq!(b.held(Part::General, None).0, 0);
}

#[tokio::test]
async fn one_that_must_go_alone_is_not_kept_out_by_messages_that_never_waited() {
    let b = budget(4 * MIB, MIB, MIB);
    let tiny = TINY * MEMORY_PER_BYTE;
    // Open polls of its own organization and of another.
    let _own = now(&b, Part::Relays, org(1), tiny).await.expect("tiny");
    let _other = now(&b, Part::Relays, org(2), tiny).await.expect("tiny");
    let alone = now(&b, Part::Relays, org(1), 8 * MIB).await;
    assert!(alone.is_some(), "let in beside messages that never waited");
}

#[tokio::test]
async fn one_that_must_go_alone_is_not_passed_for_ever() {
    let b = budget(4 * MIB, MIB, MIB);
    let holding = now(&b, Part::General, org(2), MIB).await.expect("room");
    let alone = {
        let b = Arc::clone(&b);
        tokio::spawn(async move {
            b.reserve(Part::General, org(1), 8 * MIB, Wait::Stream)
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(b.waiting(Part::General), 1);
    // Later ones that would fit wait behind it, or it would never be alone.
    assert!(now(&b, Part::General, org(3), MIB).await.is_none());
    drop(holding);
    let alone = tokio::time::timeout(Duration::from_secs(1), alone)
        .await
        .expect("let in once alone")
        .unwrap()
        .unwrap();
    drop(alone);
    assert!(now(&b, Part::General, org(3), MIB).await.is_some());
}

#[tokio::test]
async fn a_waiter_that_hangs_up_leaves_the_queue() {
    let b = budget(4 * MIB, MIB, MIB);
    let full = now(&b, Part::General, org(9), 4 * MIB).await.expect("room");
    let mut gone = Vec::new();
    for _ in 0..MAX_WAITING {
        let b = Arc::clone(&b);
        gone.push(tokio::spawn(async move {
            b.reserve(Part::General, org(1), 2 * MIB, Wait::Call).await
        }));
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(b.waiting(Part::General), MAX_WAITING);
    for task in &gone {
        task.abort();
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(b.waiting(Part::General), 0);
    // The organization's next call waits, and gets in once there is room.
    let next = {
        let b = Arc::clone(&b);
        tokio::spawn(async move { b.reserve(Part::General, org(1), 2 * MIB, Wait::Call).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(full);
    let got = tokio::time::timeout(Duration::from_secs(1), next)
        .await
        .expect("let in")
        .unwrap()
        .expect("not refused");
    assert_eq!(got.bytes(), 2 * MIB);
}

#[tokio::test]
async fn waiters_are_served_by_organization_in_turn() {
    // Room for two waiters once the first holder leaves.
    let b = budget(8 * MIB, MIB, MIB);
    let holding = now(&b, Part::General, org(9), 4 * MIB).await.expect("room");
    let holding2 = now(&b, Part::General, org(8), 4 * MIB).await.expect("room");
    let mut tasks = HashMap::new();
    // Organization 1 queues three, then organization 2 one.
    for (o, tag) in [(1, "a1"), (1, "a2"), (1, "a3"), (2, "b1")] {
        let b = Arc::clone(&b);
        tasks.insert(
            tag,
            tokio::spawn(async move {
                b.reserve(Part::General, org(o), 2 * MIB, Wait::Stream)
                    .await
            }),
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(holding);
    // The second organization's first goes before the first's second.
    let a1 = tasks.remove("a1").unwrap();
    let b1 = tasks.remove("b1").unwrap();
    let a1 = tokio::time::timeout(Duration::from_secs(1), a1)
        .await
        .expect("a1")
        .unwrap()
        .unwrap();
    let b1 = tokio::time::timeout(Duration::from_secs(1), b1)
        .await
        .expect("b1")
        .unwrap()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!tasks["a2"].is_finished());
    drop((a1, b1, holding2));
    for (_, t) in tasks {
        drop(
            tokio::time::timeout(Duration::from_secs(1), t)
                .await
                .expect("let in")
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(b.held(Part::General, None).0, 0);
}

#[tokio::test(start_paused = true)]
async fn a_call_waits_at_most_its_time_and_behind_a_bounded_queue() {
    let b = budget(4 * MIB, MIB, MIB);
    let _full = now(&b, Part::General, org(1), 4 * MIB).await.expect("room");
    let waited = b.reserve(Part::General, org(2), MIB, Wait::Call).await;
    assert_eq!(waited.err(), Some(Refused::Waited));
    assert_eq!(b.waiting(Part::General), 0);

    let mut waiting = Vec::new();
    for _ in 0..MAX_WAITING {
        let b = Arc::clone(&b);
        waiting.push(tokio::spawn(async move {
            b.reserve(Part::General, org(3), MIB, Wait::Call)
                .await
                .err()
        }));
    }
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        b.reserve(Part::General, org(3), MIB, Wait::Call)
            .await
            .err(),
        Some(Refused::TooManyWaiting)
    );
    // Others are not held back by it.
    assert_eq!(b.waiting(Part::General), MAX_WAITING);
    for w in waiting {
        assert_eq!(w.await.unwrap(), Some(Refused::Waited));
    }
    assert_eq!(b.waiting(Part::General), 0);
}

#[tokio::test]
async fn answers_get_in_while_general_is_full_and_relays_have_their_own_part() {
    let b = budget(10 * MIB, 4 * MIB, 4 * MIB);
    let _a = now(&b, Part::General, org(1), 5 * MIB).await.expect("room");
    let _b = now(&b, Part::General, org(2), 5 * MIB).await.expect("room");
    assert!(now(&b, Part::General, org(3), MIB).await.is_none());
    assert!(now(&b, Part::Answers, org(1), MIB).await.is_some());
    assert!(now(&b, Part::Relays, org(1), MIB).await.is_some());
}

#[tokio::test]
async fn answers_use_the_general_part_when_it_has_room() {
    let b = budget(10 * MIB, 2 * MIB, MIB);
    let _own = now(&b, Part::Answers, org(1), MIB).await.expect("room");
    let borrowed = now(&b, Part::Answers, org(1), 3 * MIB)
        .await
        .expect("general");
    assert_eq!(borrowed.part(), Part::General);
}

#[tokio::test]
async fn a_waiter_that_gives_up_does_not_hold_back_the_next() {
    let b = budget(4 * MIB, MIB, MIB);
    let full = now(&b, Part::General, org(1), 4 * MIB).await.expect("room");
    // Gives up at once.
    assert!(now(&b, Part::General, org(2), 2 * MIB).await.is_none());
    let next = {
        let b = Arc::clone(&b);
        tokio::spawn(async move { b.reserve(Part::General, org(2), MIB, Wait::Stream).await })
    };
    tokio::time::sleep(Duration::from_millis(5)).await;
    drop(full);
    let got = tokio::time::timeout(Duration::from_secs(1), next)
        .await
        .expect("let in")
        .unwrap()
        .unwrap();
    assert_eq!(got.bytes(), MIB);
}

/// A body of the given frames, then pending for ever, or ended.
struct Frames {
    frames: VecDeque<Bytes>,
    end: bool,
}

impl http_body::Body for Frames {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Bytes>, Self::Error>>> {
        match self.frames.pop_front() {
            Some(b) => Poll::Ready(Some(Ok(http_body::Frame::data(b)))),
            None if self.end => Poll::Ready(None),
            None => Poll::Pending,
        }
    }
}

fn message(len: usize) -> Vec<u8> {
    let mut m = vec![0u8];
    m.extend_from_slice(&(len as u32).to_be_bytes());
    m.extend(std::iter::repeat_n(7u8, len));
    m
}

fn gated(
    b: &Arc<ReceiveBudget>,
    frames: Vec<Vec<u8>>,
    end: bool,
) -> (GatedBody<Frames>, ReceivedBytes) {
    gated_within(b, frames, end, usize::MAX)
}

fn gated_within(
    b: &Arc<ReceiveBudget>,
    frames: Vec<Vec<u8>>,
    end: bool,
    max_message: usize,
) -> (GatedBody<Frames>, ReceivedBytes) {
    let received = ReceivedBytes::default();
    let body = GatedBody {
        body: Frames {
            frames: frames.into_iter().map(Bytes::from).collect(),
            end,
        },
        budget: Arc::clone(b),
        max_message,
        stream_window: STREAM_WINDOW_BYTES as usize,
        connection: None,
        part: Part::General,
        org: org(1),
        wait: Wait::Call,
        received: received.clone(),
        pending: BytesMut::new(),
        phase: Phase::Prefix,
        ended: false,
    };
    (body, received)
}

async fn read_all(body: &mut GatedBody<Frames>) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    while let Some(frame) =
        std::future::poll_fn(|cx| http_body::Body::poll_frame(Pin::new(&mut *body), cx)).await
    {
        let frame = frame.map_err(|e| e.to_string())?;
        if let Ok(data) = frame.into_data() {
            out.extend_from_slice(&data);
        }
    }
    Ok(out)
}

#[tokio::test]
async fn messages_pass_whole_and_each_is_reserved() {
    let b = budget(100 * MIB, MIB, MIB);
    let mut two = message(200 * 1024);
    two.extend(message(300 * 1024));
    // Cut at odd places, the second prefix split across frames.
    let cut = 200 * 1024 + PREFIX + 2;
    let frames = vec![two[..7].to_vec(), two[7..cut].to_vec(), two[cut..].to_vec()];
    let (mut body, received) = gated(&b, frames, true);
    let out = read_all(&mut body).await.unwrap();
    assert_eq!(out, two);
    let held = received.take();
    assert_eq!(
        held.bytes(),
        (200 * 1024 + PREFIX + 300 * 1024 + PREFIX) * MEMORY_PER_BYTE
    );
    drop(held);
    assert_eq!(b.held(Part::General, None).0, 0);
}

#[tokio::test(start_paused = true)]
async fn a_prefix_with_nothing_behind_it_is_given_back_in_time() {
    let b = budget(100 * MIB, MIB, MIB);
    let len = MIB;
    let m = message(len);
    let (mut body, received) = gated(&b, vec![m[..PREFIX + 10].to_vec()], false);
    let started = tokio::time::Instant::now();
    let error = read_all(&mut body).await.expect_err("fails");
    assert!(error.contains("did not arrive"), "{error}");
    let allowed = BODY_GRACE + Duration::from_secs_f64(len as f64 / BODY_RATE as f64);
    assert!(started.elapsed() >= allowed, "{:?}", started.elapsed());
    assert_eq!(received.take().bytes(), 0);
    assert_eq!(b.held(Part::General, None).0, 0);
}

#[tokio::test]
async fn a_message_over_the_limit_is_passed_on_holding_nothing() {
    let b = budget(4 * MIB, MIB, MIB);
    let _full = now(&b, Part::General, org(2), 4 * MIB).await.expect("room");
    let m = message(2 * MIB);
    let (mut body, received) = gated_within(&b, vec![m.clone()], true, MIB);
    // Passed on at once, for the service to refuse by its length: not
    // held back as busy.
    let out = tokio::time::timeout(Duration::from_secs(1), read_all(&mut body))
        .await
        .expect("not held back")
        .unwrap();
    assert_eq!(out, m);
    assert_eq!(received.take().bytes(), 0);
    assert_eq!(b.waiting(Part::General), 0);
}

#[tokio::test(start_paused = true)]
async fn a_request_body_that_stops_arriving_is_given_back_in_time() {
    let b = budget(100 * MIB, MIB, MIB);
    let received = ReceivedBytes::default();
    let declared = 4 * MIB;
    received.push(
        b.reserve(
            Part::General,
            org(1),
            declared * MEMORY_PER_BYTE,
            Wait::Call,
        )
        .await
        .unwrap(),
    );
    let mut body = ReservingBody::new(
        Frames {
            frames: [Bytes::from(vec![1u8; 1024])].into(),
            end: false,
        },
        Arc::clone(&b),
        org(1),
        received.clone(),
        declared,
    );
    let started = tokio::time::Instant::now();
    let error = loop {
        match std::future::poll_fn(|cx| http_body::Body::poll_frame(Pin::new(&mut body), cx)).await
        {
            Some(Ok(_)) => continue,
            Some(Err(e)) => break e.to_string(),
            None => panic!("the body never ends"),
        }
    };
    assert!(error.contains("did not arrive"), "{error}");
    let allowed = BODY_GRACE + Duration::from_secs_f64(declared as f64 / BODY_RATE as f64);
    assert!(started.elapsed() >= allowed, "{:?}", started.elapsed());
    assert_eq!(b.held(Part::General, None).0, 0);
}

#[tokio::test(start_paused = true)]
async fn a_message_that_finds_no_room_in_time_is_refused_as_busy() {
    let b = budget(4 * MIB, MIB, MIB);
    let _full = now(&b, Part::General, org(2), 4 * MIB).await.expect("room");
    let (mut body, _received) = gated(&b, vec![message(MIB)], true);
    let error = read_all(&mut body).await.expect_err("refused");
    assert!(error.contains("busy receiving"), "{error}");
    assert!(!error.contains("too large") && !error.contains("larger than max"));
}

#[test]
fn parts_are_split_from_the_total() {
    let sizes = Sizes::of_total(1000);
    assert_eq!(
        (sizes.general, sizes.answers, sizes.relays, sizes.held_back),
        (480, 200, 120, 200)
    );
    assert_eq!(
        part_of("/orcher.v1.ExecutionService/CompleteTaskExecution", false),
        Part::Answers
    );
    assert_eq!(part_of(SESSION_METHOD, false), Part::Answers);
    assert_eq!(
        part_of("/orcher.v1.ActorService/InvokeOperation", false),
        Part::General
    );
    // An answer relayed to the engine that waits for it is an answer: the
    // relayed calls waiting for it hold the relays' part.
    assert_eq!(
        part_of("/orcher.v1.ActorService/CompleteActorOperation", true),
        Part::Answers
    );
    assert_eq!(
        part_of("/orcher.v1.ActorService/InvokeOperation", true),
        Part::Relays
    );
}

#[tokio::test(start_paused = true)]
async fn many_prefixes_with_nothing_behind_them_hold_nothing_for_long() {
    let b = budget(64 * MIB, 8 * MIB, 8 * MIB);
    let mut bodies = Vec::new();
    for _ in 0..50 {
        let (body, received) = gated(&b, vec![message(4 * MIB)[..PREFIX].to_vec()], false);
        bodies.push((body, received));
    }
    let reads = bodies.into_iter().map(|(mut body, received)| async move {
        let outcome = read_all(&mut body).await;
        drop(received);
        outcome
    });
    let outcomes = futures::future::join_all(reads).await;
    // Each either waited its time for room or held it until its body's
    // time ran out; none holds anything now.
    assert!(outcomes.iter().all(Result::is_err));
    assert_eq!(b.held(Part::General, None).0, 0);
    assert_eq!(b.waiting(Part::General), 0);
}

/// The room a message takes follows its bytes: a handler that hands them to
/// work of its own, which outlives the call as a task completion does,
/// keeps it until that work lets them go, though its caller hung up.
#[tokio::test]
async fn a_caller_that_hangs_up_frees_nothing_until_the_bytes_are_gone() {
    use tower::Service;
    let b = budget(100 * MIB, 100 * MIB, MIB);
    let (done_tx, done_rx) = oneshot::channel::<()>();
    let done_rx = Arc::new(Mutex::new(Some(done_rx)));
    let (applied_tx, applied_rx) = oneshot::channel::<()>();
    let applied_tx = Arc::new(Mutex::new(Some(applied_tx)));
    let inner = tower::service_fn(move |request: http::Request<tonic::body::BoxBody>| {
        let done_rx = done_rx.lock().unwrap().take();
        let applied_tx = applied_tx.lock().unwrap().take();
        async move {
            let (parts, mut body) = request.into_parts();
            // Read it whole, as tonic does.
            while let Some(frame) =
                std::future::poll_fn(|cx| http_body::Body::poll_frame(Pin::new(&mut body), cx))
                    .await
            {
                frame.unwrap();
            }
            let received = take_received(&parts.extensions);
            // Applied apart, as a completion is.
            tokio::spawn(async move {
                let _ = done_rx.unwrap().await;
                drop(received);
                let _ = applied_tx.unwrap().send(());
            });
            std::future::pending::<()>().await;
            Ok::<_, std::convert::Infallible>(http::Response::new(tonic::body::empty_body()))
        }
    });
    let mut service = ReceiveBudgetLayer::new(Arc::clone(&b), usize::MAX).layer(inner);
    let body = Frames {
        frames: [Bytes::from(message(MIB))].into(),
        end: true,
    };
    let request = http::Request::builder()
        .uri("/orcher.v1.ExecutionService/CompleteTaskExecution")
        .body(body)
        .unwrap();
    let call = Service::<http::Request<Frames>>::call(&mut service, request);
    // The caller hangs up once the handler has the message.
    let _ = tokio::time::timeout(Duration::from_millis(100), call).await;
    assert_eq!(
        b.held(Part::Answers, None).0,
        (MIB + PREFIX) * MEMORY_PER_BYTE
    );
    done_tx.send(()).unwrap();
    applied_rx.await.unwrap();
    assert_eq!(b.held(Part::Answers, None).0, 0);
}

/// A caller that names itself a relay is counted in the relay part, under
/// the organization its credential gave, at most half of it.
#[tokio::test]
async fn a_caller_that_sets_the_relay_header_itself_gets_half_the_relay_part() {
    use tower::Service;
    let b = budget(100 * MIB, 100 * MIB, 8 * MIB);
    let inner = tower::service_fn(|request: http::Request<tonic::body::BoxBody>| async move {
        let (_, mut body) = request.into_parts();
        while let Some(frame) =
            std::future::poll_fn(|cx| http_body::Body::poll_frame(Pin::new(&mut body), cx)).await
        {
            if let Err(e) = frame {
                return Ok::<_, std::convert::Infallible>(e.into_http());
            }
        }
        // Held while the "call" lasts.
        tokio::time::sleep(Duration::from_millis(300)).await;
        Ok(http::Response::new(tonic::body::empty_body()))
    });
    let mut service = ReceiveBudgetLayer::new(Arc::clone(&b), usize::MAX).layer(inner);
    let request = || {
        let mut request = http::Request::builder()
            .uri("/orcher.v1.ActorService/InvokeOperation")
            .header(crate::grpc::forward::FORWARDED_BY_HEADER, "node-x")
            // A header naming another organization counts for nothing.
            .header(
                crate::grpc::tenant::ORGANIZATION_METADATA_KEY,
                Uuid::from_u128(2).to_string(),
            )
            .body(Frames {
                frames: [Bytes::from(message(MIB))].into(),
                end: true,
            })
            .unwrap();
        request
            .extensions_mut()
            .insert(crate::grpc::auth_layer::TenantContext {
                organization_id: org(1),
            });
        request
    };
    let first = tokio::spawn(Service::<http::Request<Frames>>::call(
        &mut service,
        request(),
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        b.held(Part::Relays, org(1)).1,
        (MIB + PREFIX) * MEMORY_PER_BYTE
    );
    assert_eq!(b.held(Part::Relays, org(2)).1, 0);
    // A second would take it past half: it waits.
    let second = tokio::spawn(Service::<http::Request<Frames>>::call(
        &mut service,
        request(),
    ));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(b.waiting(Part::Relays), 1);
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(b.held(Part::Relays, None).0, 0);
}

#[tokio::test]
async fn what_waiting_messages_hold_back_is_counted_and_bounded() {
    let b = budget(8 * MIB, MIB, MIB);
    let full = now(&b, Part::General, org(9), 8 * MIB).await.expect("room");
    let wait = |o: u128, buffered: usize, how: Wait| {
        let b = Arc::clone(&b);
        tokio::spawn(async move {
            b.reserve_holding_back(
                Part::General,
                org(o),
                2 * MIB,
                how,
                Sending::bytes(buffered),
            )
            .await
        })
    };
    // The first waiter of an organization holds back its window, counted.
    let first = wait(1, 768 * 1024, Wait::Call);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(b.held_back(Part::General, org(1)), 768 * 1024);
    assert_eq!(b.held(Part::General, org(1)).1, 0);
    // One more would take it past an eighth of the part: refused at once.
    let second = wait(1, 768 * 1024, Wait::Call);
    let refused = tokio::time::timeout(Duration::from_millis(200), second)
        .await
        .expect("at once")
        .unwrap();
    assert_eq!(refused.err(), Some(Refused::TooManyWaiting));
    // A stream's next message always waits.
    let stream = wait(1, 768 * 1024, Wait::Stream);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(b.held_back(Part::General, org(1)), 2 * 768 * 1024);
    drop(full);
    for task in [first, stream] {
        let got = tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("let in")
            .unwrap()
            .expect("not refused");
        assert_eq!(got.bytes(), 2 * MIB);
        drop(got);
    }
    // Once let in, what was held back is the message's own room.
    assert_eq!(b.held(Part::General, None).0, 0);
    assert_eq!(b.held_back(Part::General, org(1)), 0);
}

async fn waiter(
    b: &Arc<ReceiveBudget>,
    part: Part,
    o: u128,
    bytes: usize,
) -> tokio::task::JoinHandle<Result<Reservation, Refused>> {
    let b = Arc::clone(b);
    let task = tokio::spawn(async move { b.reserve(part, org(o), bytes, Wait::Stream).await });
    tokio::time::sleep(Duration::from_millis(10)).await;
    task
}

#[tokio::test]
async fn answers_behind_one_held_up_by_their_part_may_still_use_the_general_part() {
    let b = budget(100 * MIB, 10 * MIB, 10 * MIB);
    let answers_full = now(&b, Part::Answers, org(9), 5 * MIB).await.expect("room");
    let _other = now(&b, Part::Answers, org(8), 4 * MIB).await.expect("room");
    // Organization 1's answer must go alone in the answers' part...
    let _alone = waiter(&b, Part::Answers, 1, 8 * MIB).await;
    // ...which does not keep another organization's answer out of the
    // general part's free room.
    let later = now(&b, Part::Answers, org(2), 10 * MIB).await;
    assert_eq!(later.expect("let in").part(), Part::General);
    drop(answers_full);
}

#[tokio::test]
async fn the_waiter_protected_is_the_oldest_its_own_half_lets_in() {
    let b = budget(8 * MIB, MIB, MIB);
    // Organization 1 holds its half: its waiter is kept out by that alone.
    let own = now(&b, Part::General, org(1), 4 * MIB).await.expect("room");
    let _kept_by_half = waiter(&b, Part::General, 1, 2 * MIB).await;
    let holder = now(&b, Part::General, org(3), 3 * MIB).await.expect("room");
    // Organization 2's large message needs the part alone, behind it.
    let large = waiter(&b, Part::General, 2, 6 * MIB).await;
    // A later one that fits is not let past the large one.
    assert!(now(&b, Part::General, org(4), MIB).await.is_none());
    drop((own, holder));
    let large = tokio::time::timeout(Duration::from_secs(1), large)
        .await
        .expect("the large one goes in")
        .unwrap()
        .unwrap();
    assert_eq!(large.bytes(), 6 * MIB);
}

#[tokio::test]
async fn small_messages_do_not_pass_a_waiter_held_up_by_its_part() {
    let b = budget(8 * MIB, MIB, MIB);
    let holder = now(&b, Part::General, org(3), 3 * MIB).await.expect("room");
    let large = waiter(&b, Part::General, 2, 6 * MIB).await;
    // A small one would take room the large one waits for.
    let small = SMALL * MEMORY_PER_BYTE;
    assert!(now(&b, Part::General, org(4), small).await.is_none());
    // A tiny one still never waits.
    assert!(now(&b, Part::General, org(4), TINY * MEMORY_PER_BYTE)
        .await
        .is_some());
    drop(holder);
    assert!(tokio::time::timeout(Duration::from_secs(1), large)
        .await
        .expect("let in")
        .unwrap()
        .is_ok());
}

#[tokio::test]
async fn one_organizations_tiny_messages_fill_no_more_than_its_half_for_the_others() {
    let b = budget(8 * MIB, MIB, MIB);
    let tiny = TINY * MEMORY_PER_BYTE;
    let mut open = Vec::new();
    // Far more than the part, from one organization.
    while b.held(Part::General, org(1)).1 < 12 * MIB {
        open.push(now(&b, Part::General, org(1), tiny).await.expect("tiny"));
    }
    // The other half is still there for another organization.
    let other = now(&b, Part::General, org(2), 3 * MIB).await;
    assert!(other.is_some());
    drop((open, other));
    assert_eq!(b.held(Part::General, None).0, 0);
}

#[tokio::test]
async fn what_a_waiter_holds_back_never_keeps_it_out() {
    // A message a little under half its part, waiting for the part.
    let b = budget(100 * MIB, MIB, MIB);
    let other = now(&b, Part::General, org(2), 95 * MIB)
        .await
        .expect("room");
    let task = {
        let b = Arc::clone(&b);
        tokio::spawn(async move {
            b.reserve_holding_back(
                Part::General,
                org(1),
                49 * MIB,
                Wait::Call,
                Sending::bytes(MIB),
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(b.held_back(Part::General, org(1)), MIB);
    drop(other);
    let got = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("let in once the part is free")
        .unwrap()
        .expect("not refused");
    assert_eq!(got.bytes(), 49 * MIB);
}

#[tokio::test]
async fn sessions_waiting_together_are_let_in_as_their_part_empties() {
    // Answers otherwise empty, the general part full: what many sessions'
    // next messages hold back does not keep them out of the answers' part.
    let b = budget(4 * MIB, 10 * MIB, MIB);
    let _general = now(&b, Part::General, org(9), 4 * MIB).await.expect("room");
    let mut sessions = Vec::new();
    for _ in 0..130 {
        let b = Arc::clone(&b);
        sessions.push(tokio::spawn(async move {
            b.reserve_holding_back(
                Part::Answers,
                org(1),
                2 * MIB,
                Wait::Stream,
                Sending::bytes(MIB),
            )
            .await
        }));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let done = sessions.iter().filter(|s| s.is_finished()).count();
    // Its half of the answers' part: two at a time.
    assert_eq!(done, 2, "let in at once");
    for s in sessions {
        drop(
            tokio::time::timeout(Duration::from_secs(5), s)
                .await
                .expect("every session's message gets in in turn")
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(b.held_back(Part::Answers, org(1)), 0);
}

#[tokio::test]
async fn one_connections_waiting_calls_hold_back_no_more_than_its_window_allows() {
    let b = budget(64 * MIB, MIB, MIB);
    let _full = now(&b, Part::General, org(9), 64 * MIB)
        .await
        .expect("room");
    let on = |port: u16| Sending {
        bytes: MIB,
        connection: Some(std::net::SocketAddr::from(([127, 0, 0, 1], port))),
        connection_limit: 2 * MIB,
        window: MIB,
    };
    let wait = |sending: Sending| {
        let b = Arc::clone(&b);
        tokio::spawn(async move {
            b.reserve_holding_back(Part::General, org(1), 2 * MIB, Wait::Call, sending)
                .await
        })
    };
    let (a1, a2) = (wait(on(1)), wait(on(1)));
    tokio::time::sleep(Duration::from_millis(20)).await;
    // A third on the same connection would fill its window: refused at once.
    let a3 = tokio::time::timeout(Duration::from_millis(200), wait(on(1)))
        .await
        .expect("at once")
        .unwrap();
    assert_eq!(a3.err(), Some(Refused::TooManyWaiting));
    // Another connection's still waits.
    let other = wait(on(2));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!other.is_finished());
    assert_eq!(b.held_back(Part::General, org(1)), 3 * MIB);
    for t in [a1, a2, other] {
        t.abort();
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(b.held_back(Part::General, org(1)), 0);
}

#[tokio::test]
async fn a_connection_carries_a_bounded_number_of_sessions_each_keeping_a_window() {
    let b = budget(64 * MIB, MIB, MIB);
    let here = std::net::SocketAddr::from(([127, 0, 0, 1], 7));
    let places: Vec<_> = (0..MAX_SESSIONS_PER_CONNECTION)
        .map(|_| b.open_session(here).expect("a place"))
        .collect();
    assert!(b.open_session(here).is_none(), "one more would be refused");
    // Another connection still has its places.
    let elsewhere = b
        .open_session(std::net::SocketAddr::from(([127, 0, 0, 1], 8)))
        .expect("a place elsewhere");
    let _full = now(&b, Part::General, org(9), 64 * MIB)
        .await
        .expect("room");
    let call = |sending: Sending| {
        let b = Arc::clone(&b);
        tokio::spawn(async move {
            b.reserve_holding_back(Part::General, org(1), 2 * MIB, Wait::Call, sending)
                .await
        })
    };
    let on_here = Sending {
        bytes: MIB,
        connection: Some(here),
        connection_limit: MAX_SESSIONS_PER_CONNECTION * MIB,
        window: MIB,
    };
    // Its sessions keep every window the connection has for waiting: a call
    // that has to wait there is refused at once.
    let refused = tokio::time::timeout(Duration::from_millis(200), call(on_here))
        .await
        .expect("at once")
        .unwrap();
    assert_eq!(refused.err(), Some(Refused::TooManyWaiting));
    // Once one closes, its window is the calls' again, and the place too.
    drop(places.into_iter().next());
    let waits = call(on_here);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!waits.is_finished(), "waits for room");
    assert!(b.open_session(here).is_some());
    waits.abort();
    drop(elsewhere);
}

/// Sessions opened on one connection past its bound are refused at open,
/// and each one's place is freed when its session ends.
#[tokio::test]
async fn sessions_past_a_connections_bound_are_refused_at_open() {
    use tower::Service;
    let b = budget(64 * MIB, MIB, MIB);
    let open = Arc::new(std::sync::Mutex::new(Vec::new()));
    let inner = tower::service_fn({
        let open = Arc::clone(&open);
        move |request: http::Request<tonic::body::BoxBody>| {
            let open = Arc::clone(&open);
            async move {
                let (parts, _) = request.into_parts();
                let response = match session_refused(&parts.extensions) {
                    Some(refused) => refused.into_http(),
                    None => {
                        // The session keeps its request's extensions while
                        // it is open.
                        open.lock().unwrap().push(parts.extensions);
                        http::Response::new(tonic::body::empty_body())
                    }
                };
                Ok::<_, std::convert::Infallible>(response)
            }
        }
    });
    let mut service = ReceiveBudgetLayer::new(Arc::clone(&b), usize::MAX).layer(inner);
    let mut on = |port: u16| {
        let mut request = http::Request::builder()
            .uri(SESSION_METHOD)
            .body(Frames {
                frames: Default::default(),
                end: true,
            })
            .unwrap();
        request
            .extensions_mut()
            .insert(tonic::transport::server::TcpConnectInfo {
                local_addr: None,
                remote_addr: Some(std::net::SocketAddr::from(([10, 0, 0, 1], port))),
            });
        Service::<http::Request<Frames>>::call(&mut service, request)
    };
    let refused = |response: &http::Response<_>| {
        tonic::Status::from_header_map(response.headers())
            .is_some_and(|s| s.code() == tonic::Code::ResourceExhausted)
    };
    for _ in 0..MAX_SESSIONS_PER_CONNECTION {
        assert!(!refused(&on(1).await.unwrap()));
    }
    assert!(refused(&on(1).await.unwrap()), "one more on the connection");
    assert!(
        !refused(&on(2).await.unwrap()),
        "another connection's opens"
    );
    // A session on the first connection ends: another may open there.
    drop(open.lock().unwrap().remove(0));
    assert!(!refused(&on(1).await.unwrap()));
    assert!(refused(&on(1).await.unwrap()));
}
