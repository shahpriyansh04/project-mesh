# Product

<!-- impeccable:product-schema 1 -->

`docs/PRD.md` is the source for what the product does. This file only adds what design work needs.

## Platform

web

## Stack

One Go binary for macOS, Windows and Linux with a command-line tool. The dashboard is React with TypeScript, built with Vite and embedded in the binary.

## Users

Developers in small teams, students and hobbyists with a project of several services that has outgrown one machine. The owner has startup product teams in mind first.

## Product Purpose

Project Mesh runs a project of several services as one distributed system on ordinary machines. It routes HTTP calls between services, keeps answering when a machine fails, and stops marked retries from running twice. It does not start the services itself: they already run and are registered with it.

## Positioning

No rewrite needed: services in any language join as they are, on whatever machines the team has.

## Operating Context

- Three home laptops are the reference setup. Any number of machines can join.
- People check the dashboard to learn whether all is well, and to see what to fix if not. Dark is the default theme.
- The same work can be done from the terminal.

## Capabilities and Constraints

- The dashboard works offline and under a strict content security policy: no outside fonts, scripts or images.
- A learning, hobby and resume project, not production software.

## Brand Commitments

- Name: Project Mesh (called a placeholder in the PRD). A wordmark and favicon exist.

## Evidence on Hand

Measured results are in `docs/RESULTS.md`. There are no users, testimonials or customers. Do not invent any.

## Product Principles

- Say first whether all is well, in plain words. Then show the proof.
- Never claim more than the node knows: sampled is called sampled, unknown is called unknown.
- Work with the project and the machines the team already has.
