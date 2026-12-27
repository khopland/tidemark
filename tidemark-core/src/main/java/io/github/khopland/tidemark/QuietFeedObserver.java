package io.github.khopland.tidemark;


/** An observer that fails neither what it observes nor the observers after it. */
record QuietFeedObserver(FeedObserver observer) implements FeedObserver {

    @Override
    public Scope openPollScope(String feed, String partition, boolean replay) {
        Scope scope = Failures.observed(() -> {}, () -> observer.openPollScope(feed, partition, replay));
        return new Scope() {
            @Override
            public void onError(Throwable error) {
                Failures.observe(() -> scope.onError(error));
            }

            @Override
            public void close() {
                Failures.observe(scope::close);
            }
        };
    }

    @Override
    public void onPollCompleted(Poll poll) {
        Failures.observe(() -> observer.onPollCompleted(poll));
    }
}
