# How to efficiently review AI-generated code

I think **code review is becoming one of the biggest bottlenecks in AI-assisted software engineering.** An engineer can now generate thousands of lines of code in minutes, but understanding the implications of those changes can still take hours.

If I were leading an engineering organization today, I would redesign the entire development and review workflow around this problem.

The guiding principle would be **humans own correctness, architecture and risk, while AI handles as much verification work as possible.**

## 1. Move code review upstream

The most expensive mistake is letting an agent implement the wrong solution correctly.

Before allowing an agent to implement a substantial feature, ask it to produce an implementation plan that covers the following areas.

- Proposed architecture and design decisions
- Existing components it will reuse
- Files and services it expects to modify
- API and database schema changes
- Failure scenarios and edge cases
- Testing strategy
- Backward compatibility and rollout strategy

The engineer reviews and approves the plan before implementation begins.

Spending 10 minutes reviewing a design could prevent an hour of reviewing an unnecessary implementation.

## 2. Introduce a multi-stage review pipeline

I would establish the following workflow for an engineering team.

```mermaid
flowchart TD
    A[Requirements] --> B[AI generates implementation plan]
    B --> C{Human design review}
    C -->|Revise| B
    C -->|Approve| D[AI implements code and tests]
    D --> E[Automated CI checks]
    D --> F[Independent AI code review]
    D --> G[AI validates requirements]
    E --> H{All checks pass?}
    F --> H
    G --> H
    H -->|No| D
    H -->|Yes| I[Human code review]
    I -->|Changes requested| D
    I -->|Approved| J[Merge and deploy]
    J --> K[Production monitoring]
```

By the time a human reviewer receives a pull request, most mechanical issues and readily identifiable defects should already have been addressed.

OpenAI uses a similar approach internally, automatically reviewing every pull request. [Its research](https://openai.com/safety-alignment/scaling-code-verification/) also found that giving AI reviewers repository-wide access and code execution capabilities improved defect detection and reduced false alarms.

## 3. Use independent AI agents to review code

I would separate the responsibilities of the implementation agent and the review agents.

| Agent | Responsibility |
|---|---|
| Implementation agent | Writes code and unit tests |
| Correctness reviewer | Finds logical errors and edge cases |
| Architecture reviewer | Evaluates design, coupling and unnecessary complexity |
| Security reviewer | Checks authorization, data exposure and dependencies |
| Performance reviewer | Identifies inefficient queries, memory usage and scalability issues |
| Test reviewer | Identifies missing scenarios and inadequate assertions |

These reviews can run in parallel. For smaller changes, a single independent reviewer can cover multiple responsibilities.

**The important detail is independence.** Start the reviewer in a fresh context with access to the original requirements, repository and proposed changes. Avoid giving it the implementation agent's entire conversation and justifications.

You want it to challenge the implementation's assumptions.

### A prompt I would use for an AI reviewer

```text
Act as a senior staff engineer reviewing this pull request.

Read the original requirements and inspect the complete
repository, including relevant callers and dependencies.

Independently evaluate the implementation.

Focus on:
1. Incorrect business logic
2. Missing requirements and edge cases
3. Race conditions and concurrency issues
4. Partial failures, retries and idempotency
5. Authorization and data isolation
6. Backward compatibility
7. Performance and scalability
8. Unnecessary abstractions and complexity
9. Missing or weakened tests

For each finding, provide:
- Severity
- File and line number
- Concrete failure scenario
- Evidence or reproduction steps
- Recommended fix

Prioritize actionable findings.
Avoid subjective style suggestions.
Clearly distinguish confirmed defects from hypotheses.
Do not modify any code.
```

I would also configure the reviewer to minimize noise. An AI reviewer that produces 30 questionable comments on every PR can create additional work for engineers.

## 4. Change how humans review code

I would encourage engineers to use a **top-down, risk-based review strategy**.

| Review area | Primary reviewer | Human attention |
|---|---|---|
| Formatting and naming conventions | CI and linters | Minimal |
| Syntax and type correctness | Compiler and CI | Minimal |
| Boilerplate code | AI | Low |
| Unit test completeness | AI and human | Medium |
| Maintainability and simplicity | Human and AI | High |
| Business logic | Human | High |
| Architecture decisions | Human | High |
| Authentication and authorization | Domain expert | Critical |
| Financial transactions | Domain expert | Critical |
| Data migrations and deletion | Domain expert | Critical |
| Distributed system consistency | Domain expert | Critical |

Humans should understand the complete change, while allocating their deepest scrutiny to the areas where mistakes have the greatest consequences.

### Example — reviewing a payment service

Suppose an AI agent generates 1,500 lines of code to implement a payment processing feature.

As a reviewer, I would start with these questions.

- What happens if the payment succeeds but the database write fails?
- What happens if the client retries after a timeout?
- Can two concurrent requests charge the customer twice?
- What happens if an event is delivered multiple times?
- How does the system recover from a partial failure?
- Can we reconcile inconsistent transaction states?
- Can we safely roll back the deployment?

Then I would trace the relevant execution paths through the actual implementation.

These questions are likely to uncover more consequential issues than spending the same amount of time inspecting repetitive DTOs, serializers and framework boilerplate.

## 5. Treat AI-generated tests with skepticism

This is one of my biggest concerns with agentic development.

An AI agent can misunderstand a requirement, implement that misunderstanding, and generate tests that validate the same misunderstanding.

Everything passes CI.

The implementation is still wrong.

Consider this requirement.

> Customers can withdraw up to $10,000 per calendar day.

The agent implements a rolling 24-hour withdrawal limit. It then generates comprehensive tests validating the rolling window.

You could have 100% code coverage and still violate the business requirement.

### How I would address this

- Define acceptance criteria before implementation.
- Have a separate agent generate test scenarios directly from requirements.
- Ask humans to review critical business invariants.
- Require regression tests to fail against the original buggy implementation and pass against the fix.
- Use property-based testing, mutation testing and integration testing where appropriate.
- Flag deleted tests, weakened assertions and newly skipped tests.

A [Microsoft Research study](https://www.microsoft.com/en-us/research/publication/llm-based-test-driven-interactive-code-generation-user-study-and-empirical-evaluation/) involving 15 programmers found that a test-driven interactive workflow improved participants' ability to correctly evaluate AI-generated code while reducing cognitive load.

## 6. Require AI-generated PRs to be reviewable

One of the worst practices would be allowing an agent to submit a 5,000-line PR with a two-sentence description.

I would establish the following expectations.

### Keep PRs small

For an initial team guideline, I would exclude generated artifacts and mechanical changes from the line counts below.

| Changed lines | Review expectation |
|---|---|
| Under 100 | Lightweight review |
| 100–300 | Standard review |
| 300–500 | Consider splitting |
| 500–1,000 | Strong justification required |
| Over 1,000 | Split by default |

These are suggested starting points. Conceptual complexity matters more than a strict line count. [Google's engineering practices](https://google.github.io/eng-practices/review/developer/small-cls.html) similarly recommend small, focused changes and separating unrelated refactoring from functional changes.

### Require a structured PR description

Have the coding agent automatically generate a description using this template.

```markdown
## Problem
What problem does this PR solve?

## Solution
How does the implementation solve it?

## Design decisions
What alternatives were considered and why?

## Review guide
Which files should the reviewer read first?
Where is the critical business logic?

## Behavioral changes
What changes for existing users and API consumers?

## Risks
What could go wrong?

## Verification
Which tests were executed?
What scenarios remain untested?

## Deployment
How will this be rolled out, monitored and rolled back?
```

The **review guide** is particularly valuable. An agent that understands the implementation can help the human navigate it efficiently. The human should still verify the description against the diff.

## 7. Establish different review requirements based on risk

As an engineering manager, I would avoid applying the same approval process to every change.

| Risk level | Examples | Approval policy I would recommend |
|---|---|---|
| **Low** | Documentation, formatting, mechanical changes | Automated checks and AI review, eligible for controlled auto-merge |
| **Medium** | UI features, ordinary CRUD operations | AI review and one human approval |
| **High** | Business logic, public APIs, schema changes | AI review and experienced human reviewer |
| **Critical** | Payments, identity, permissions, irreversible migrations | Independent AI reviews, two qualified human reviewers and rollout validation |

A five-line authorization change could deserve more scrutiny than a 1,000-line UI change.

## 8. Turn recurring review feedback into automation

This is where an engineering organization can achieve compounding productivity gains.

If reviewers repeatedly leave comments about the same issues, encode those expectations into the development environment.

| Recurring review feedback | Automated solution |
|---|---|
| Incorrect dependency direction | Architecture tests |
| Missing tenant isolation | Integration tests |
| Inconsistent error handling | Shared libraries and lint rules |
| Missing API documentation | API contract validation |
| Breaking existing clients | Backward compatibility checks |
| Missing database indexes | Query performance checks |
| Unnecessary custom utilities | Repository-level agent instructions |
| Insufficient logging | Observability conventions and automated checks |

Maintain repository-level instructions such as `AGENTS.md` that explain architectural constraints, preferred patterns, testing requirements and prohibited practices.

[OpenAI has described a similar practice](https://openai.com/index/harness-engineering/) of converting recurring human feedback into machine-enforceable repository rules.

## 9. Measure whether AI is actually improving engineering productivity

As an engineering leader, I would track the following metrics before and after introducing AI-assisted development.

| Metric | Desired direction |
|---|---|
| Active human review time per PR | Decrease |
| Time from development start to production | Decrease |
| Number of review iterations | Decrease |
| AI review false-positive rate | Decrease |
| Production defects per change | Stable or decrease |
| Change failure rate | Stable or decrease |
| Rollback frequency | Stable or decrease |
| Code churn within 30 days | Decrease |
| Delivered customer-facing functionality | Increase |

I would specifically avoid using lines of code generated or number of PRs merged as primary productivity metrics.

An organization that generates three times as much code but spends twice as much time reviewing and maintaining it may have accomplished very little.

---

## How I see the software engineer's role evolving

I expect the allocation of engineering time to shift considerably.

| Activity | Traditional engineering | AI-native engineering |
|---|---|---|
| Requirements clarification | 10% | 20% |
| Architecture and design | 15% | 25% |
| Writing implementation code | 40% | 10% |
| Testing and verification | 15% | 20% |
| Code review | 10% | 15% |
| Production operations | 10% | 10% |

*Illustrative allocation, not an industry benchmark.*

Given your background managing Identity, Shared Services and Billing platforms, I think this is particularly relevant. Those are domains where an implementation can look perfectly reasonable, pass every unit test and still contain a serious business or distributed systems flaw.

**The most valuable engineer in an AI-driven organization may be the one who can most efficiently determine whether a proposed solution is correct, necessary, maintainable and safe to operate in production.**

That requires strong system design skills, domain knowledge, critical thinking and the ability to build automated verification systems. Those are precisely the capabilities I would prioritize developing across an engineering team.
