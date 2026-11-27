# Instructor notes

Answer sketches for the open questions in [LAB.md](LAB.md). They are one good answer, not the only one.
Give credit for any design that keeps the rules: no mediator, no processor calls another, every
processor owns its data, and duplicates are harmless.

## Exercise 6: the exam evaluation (OAES) with the broker topology

### The setting (from the EDA lecture's mediator design)

An exam has papers; a paper has answers of three types (MCQ, true/false, descriptive). The lecture uses
two mediators ("evaluate exam", "evaluate paper") and the queues `examQ`, `paperQ`, `MCQ_Queue`,
`TF_Queue`, `Desc_Queue`, `evaluatedPaperQ`, `markSheetQ`. Messages carry ids only; processors read and
write a shared database, and the exam mediator checks `eval_status = DONE` there.

### One broker design

One topic exchange, `oaes.events`. Routing keys `<who>.<what>[.<type>]`. Each processor owns its queue(s).

| Lecture style | Record | Routing key | Published by | Carries |
|---|---|---|---|---|
| `EXAM_SUBMITTED` | `ExamSubmitted` | `exam.submitted` | exam driver (the initial event) | examId, list of paperIds |
| `PAPER_SPLIT` | `PaperSplit` | `paper.split` | paper-splitter | examId, paperId, answer count |
| `ANSWER_SUBMITTED` | `AnswerSubmitted` | `answer.submitted.mcq` / `.tf` / `.desc` | paper-splitter | examId, paperId, answerId, the answer (and the key for MCQ/TF) |
| `ANSWER_EVALUATED` | `AnswerEvaluated` | `answer.evaluated` | the three evaluators | examId, paperId, answerId, marks |
| `MARKSHEET_PREPARED` | `MarksheetPrepared` | `marksheet.prepared` | marksheet-service | examId, paperId, total marks |
| `RANKLIST_PUBLISHED` | `RanklistPublished` | `ranklist.published` | ranklist-service | examId, ranks |

| Processor | Its queue(s) and bindings | Reacts by | Keeps (its own data) |
|---|---|---|---|
| paper-splitter | `paper-splitter.exam-submitted` <- `exam.submitted` | for each paper: one `paper.split`, then one `answer.submitted.<type>` per answer | nothing, or the papers it has split (idempotency) |
| mcq-evaluator | `mcq-evaluator.answers` <- `answer.submitted.mcq` | evaluates, publishes `answer.evaluated` | processed answer ids |
| tf-evaluator | `tf-evaluator.answers` <- `answer.submitted.tf` | same | processed answer ids |
| desc-evaluator | `desc-evaluator.answers` <- `answer.submitted.desc` | same (slow; may be a human queue) | processed answer ids |
| marksheet-service | `marksheet-service.paper-split` <- `paper.split`; `marksheet-service.answer-evaluated` <- `answer.evaluated` | when all answers of a paper are in, publishes `marksheet.prepared` | per paper: expected count, set of evaluated answer ids, marks |
| ranklist-service | `ranklist-service.exam-submitted` <- `exam.submitted`; `ranklist-service.marksheet-prepared` <- `marksheet.prepared` | when every paper of the exam has a mark sheet, publishes `ranklist.published` | per exam: expected paper ids, mark sheets so far |
| (anyone else) | e.g. an audit log on `#`, a plagiarism checker on `answer.submitted.desc` | | |

The event chain:

```
exam.submitted -> paper.split + answer.submitted.{mcq,tf,desc} -> answer.evaluated
               -> marksheet.prepared -> ranklist.published
```

Where `*` and `#` help: an evaluator dashboard binds `answer.submitted.*`; an audit log binds `#`.
The routing key carries the answer type, so the topic exchange does the "IF type = MCQ" of the lecture's
evaluate-paper mediator. There is no code for it.

### The hard part: who knows "all done"?

Without a mediator nobody holds the whole flow, but somebody must notice that a paper is complete. That
job moves into the **aggregators**: marksheet-service per paper, ranklist-service per exam. So:

- `paper.split` must carry the number of answers (or their ids), and `exam.submitted` the paper ids.
  Otherwise an aggregator cannot know when to stop waiting. This is event-carried state.
- The aggregator must count **distinct** answer ids, not events. A duplicate `answer.evaluated`
  (at-least-once delivery) must not count twice: keep a set of ids, as payment-service does here.
- `answer.evaluated` may arrive **before** `paper.split` (two queues, two consumers; compare
  `Order.canMoveTo` and lesson 1). The aggregator must accept answers for a paper it has not seen yet
  and check completeness on either event.
- If one descriptive answer is never evaluated, nobody notices. A broker design needs a separate
  timeout or monitor (e.g. ranklist-service reports exams that are not complete after a deadline). In the
  mediator design the mediator would be the natural place for that timeout.

Scaling: the evaluators are stateless apart from their processed ids, so each can run as several
competing consumers on its queue (lesson 4). The aggregators keep per-paper state, so either run one
instance, or keep their state in their own database, or partition by examId.

### Compared with the lecture's mediator design

| | Lecture: mediator topology + shared database | Broker topology (above) |
|---|---|---|
| Where the flow lives | in two mediators, readable in one place | spread over the bindings and the aggregators |
| Where the state lives | in the shared database (`eval_status`) | in each processor's own store; events carry what the next one needs |
| Messages | ids only | ids plus the data needed (answer, counts, marks) |
| Detecting "paper complete" | the mediator queries the database | marksheet-service counts distinct answer ids |
| Adding a plagiarism check | change the paper mediator | add a subscriber to `answer.submitted.desc`; change nobody |
| Error handling, timeouts | natural in the mediator | needs an extra monitor; harder to see where a paper is stuck |
| Coupling | through the database schema | through event formats |

Common student mistakes:

- An "evaluate paper" processor that waits for its answers to come back. That is a mediator in disguise.
- Evaluators that write marks straight into the mark-sheet table. That is the shared database again.
- One queue for all evaluators, with an `if` on the type inside. It works, but the evaluators cannot scale
  or fail independently, and the topic exchange is not doing its job.
- Counting events instead of distinct answer ids.

## Lab step 5: expected answers

1. While the kitchen is down the state is in three places: order-service (`PAID`), the mediator's
   workflow (`WAITING_FOR_KITCHEN`), and the PrepareOrder message in `kitchen-service.prepare-order`.
2. In the broker topology nobody knows the kitchen never answered; in the mediator topology the mediator
   does, so a timeout belongs there. The mediator here has none (a good extension).
3. After `docker compose restart order-mediator` the in-memory workflow is gone. The kitchen's reply is
   logged as "an order we have no workflow for" and the order stays `PAID`. Fix: persist the workflow
   state in the mediator's own database (Richardson: the saga orchestrator's state).
4. Adding the mediator touched payment-service, kitchen-service and order-service (each got a channel and a
   listener). A new step means changing the mediator. In the broker topology a new subscriber (step 2's
   pickup screen) changed nobody.

## Exercise 7: notifications in the mediator topology

- (a) changes the mediator and notification-service. Clear and controlled: the mediator decides which
  status changes are worth telling the customer.
- (b) changes only the mediator, once. Every future listener subscribes without anyone else changing.
  That is the mediator topology using the topic model for its *outcomes* while it still uses the queue
  model for its *requests*. With three more interested teams, (b) scales better.

## Talking points for the "missing piece" slide

- The lecture's shared database and this repo's event-carried state are both valid. The choice follows
  from another decision: do the services share a database or not? With microservices (database per
  service; Richardson's ch. 4 starts from exactly this) you need event-carried state, sagas and
  idempotency. With a modular
  monolith and one database, ids-only messages are simpler.
- Ask: "the kitchen cooks from the items in PrepareOrder. What if the customer changes the order after
  paying?" (The copy is stale. You need a new event, e.g. OrderChanged, or a rule that a paid order is
  frozen. With a shared database the kitchen would read the new items, maybe halfway through cooking.)
