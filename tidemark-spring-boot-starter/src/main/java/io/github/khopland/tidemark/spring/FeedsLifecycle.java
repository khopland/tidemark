package io.github.khopland.tidemark.spring;

import io.github.khopland.tidemark.Feeds;

import org.springframework.context.SmartLifecycle;

/** Starts the feeds after what their handlers may use, and stops them before it. */
record FeedsLifecycle(Feeds feeds, boolean autoStart) implements SmartLifecycle {

    @Override
    public boolean isAutoStartup() {
        return autoStart;
    }

    @Override
    public void start() {
        feeds.start();
    }

    @Override
    public void stop() {
        feeds.close();
    }

    @Override
    public boolean isRunning() {
        return feeds.isRunning();
    }

    @Override
    public int getPhase() {
        return DEFAULT_PHASE - 100;
    }
}
