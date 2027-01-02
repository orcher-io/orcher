use super::*;
use std::time::Duration;

const MIB: usize = 1024 * 1024;

fn budget(general: usize, answers: usize, relays: usize) -> Arc<ReceiveBudget> {
    ReceiveBudget::new(Sizes {
        general,
        answers,
        relays,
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
async fn small_messages_are_counted_but_never_wait() {
    let b = budget(MIB, MIB, MIB);
    let _full = now(&b, Part::General, org(1), MIB).await.expect("room");
    let small = now(&b, Part::General, org(1), SMALL).await.expect("small");
    assert_eq!(b.held(Part::General, org(1)).1, MIB + SMALL);
    drop(small);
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
    let received = ReceivedBytes::default();
    let body = GatedBody {
        body: Frames {
            frames: frames.into_iter().map(Bytes::from).collect(),
            end,
        },
        budget: Arc::clone(b),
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
        (sizes.general, sizes.answers, sizes.relays),
        (600, 250, 150)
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
    assert_eq!(
        part_of("/orcher.v1.ExecutionService/CompleteTaskExecution", true),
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
    let mut service = ReceiveBudgetLayer::new(Arc::clone(&b)).layer(inner);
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
    let mut service = ReceiveBudgetLayer::new(Arc::clone(&b)).layer(inner);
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
