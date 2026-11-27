
const output = document.getElementById("output");
const jobContainer = document.getElementById("jobContainer");
const summary = document.getElementById("summary");

function displayMessage(message) {
    console.log(message);

    const paragraph = document.createElement("p");
    paragraph.textContent = message;

    output.appendChild(paragraph);
}

function displayJobs(jobs) {

    jobContainer.innerHTML = "";

    const completed = jobs.filter(job => job.status === "completed").length;
    const failed = jobs.filter(job => job.status === "failed").length;
    const running = jobs.filter(job => job.status === "running").length;
    const pending = jobs.filter(job => job.status === "pending").length;
    const cancelled = jobs.filter(job => job.status === "cancelled").length;

    summary.innerHTML = `
        <h3>Total Jobs: ${jobs.length}</h3>
        <p>Completed: ${completed}</p>
        <p>Running: ${running}</p>
        <p>Pending: ${pending}</p>
        <p>Failed: ${failed}</p>
        <p>Cancelled: ${cancelled}</p>
    `;

    jobs.forEach(job => {

        const card = document.createElement("div");
        card.className = "job-card";

        card.innerHTML = `
            <h3>${job.id}</h3>
            <p>Priority: ${job.priority}</p>
            <p class="${job.status}">Status: ${job.status}</p>
            <p>Retries: ${job.retryCount}</p>
            <p>Result: ${job.result || job.error || "Waiting..."}</p>
        `;

        const cancelButton = document.createElement("button");
        cancelButton.textContent = "Cancel Job";

        cancelButton.addEventListener("click", () => {
            scheduler.cancelJob(job.id);
        });

        card.appendChild(cancelButton);
        jobContainer.appendChild(card);
    });
}

// Helper function for waiting with cancellation support
function wait(milliseconds, signal) {

    return new Promise((resolve, reject) => {

        if (signal.aborted) {
            const error = new Error("Job cancelled");
            error.name = "AbortError";
            reject(error);
            return;
        }

        const timer = setTimeout(resolve, milliseconds);

        signal.addEventListener("abort", () => {

            clearTimeout(timer);

            const error = new Error("Job cancelled");
            error.name = "AbortError";

            reject(error);

        }, { once: true });
    });
}

class JobScheduler {

    constructor(options) {

        this.concurrency = options.concurrency;
        this.retryLimit = options.retryLimit;

        this.jobs = [];
        this.runningCount = 0;
        this.paused = false;
        this.started = false;
        this.shuttingDown = false;

        this.events = {};
    }

    // Register a new job
    addJob(job) {

        if (this.shuttingDown) {
            displayMessage("Scheduler is shutting down. New jobs are not allowed.");
            return;
        }

        const existingJob = this.jobs.find(item => item.id === job.id);

        if (existingJob) {
            displayMessage("Job ID already exists: " + job.id);
            return;
        }

        job.status = "pending";
        job.retryCount = 0;
        job.result = null;
        job.error = null;
        job.controller = null;

        job.dependsOn = job.dependsOn || [];
        job.delay = job.delay || 0;
        job.timeout = job.timeout || 0;

        job.availableAt = Date.now() + job.delay;

        this.jobs.push(job);

        // Higher priority jobs come first
        this.jobs.sort((a, b) => b.priority - a.priority);

        displayMessage("Job added: " + job.id);

        displayJobs(this.jobs);

        // Automatically pick up newly added jobs
        if (this.started) {
            this.pump();
        }
    }

    // Event system
    on(eventName, callback) {

        if (!this.events[eventName]) {
            this.events[eventName] = [];
        }

        this.events[eventName].push(callback);
    }

    off(eventName, callback) {

        if (!this.events[eventName]) {
            return;
        }

        this.events[eventName] =
            this.events[eventName].filter(item => item !== callback);
    }

    emit(eventName, job) {

        if (!this.events[eventName]) {
            return;
        }

        this.events[eventName].forEach(callback => {
            callback(job);
        });
    }

    // Start the scheduler
    start() {

        if (this.started) {
            return;
        }

        this.started = true;

        displayMessage("Job Scheduler started!");

        this.pump();
    }

    // Check and start pending jobs
    pump() {

        if (this.paused || !this.started) {
            return;
        }

        this.jobs.forEach(job => {

            if (this.runningCount >= this.concurrency) {
                return;
            }

            if (job.status !== "pending") {
                return;
            }

            // Check job dependencies
            const dependencies = job.dependsOn.map(id =>
                this.jobs.find(item => item.id === id)
            );

            if (dependencies.some(item => !item)) {
                job.status = "failed";
                job.error = "Dependency job not found";
                this.emit("jobFailed", job);
                displayJobs(this.jobs);
                return;
            }

            if (dependencies.some(item =>
                item.status === "failed" || item.status === "cancelled"
            )) {
                job.status = "failed";
                job.error = "A dependency job did not complete";
                this.emit("jobFailed", job);
                displayJobs(this.jobs);
                return;
            }

            if (dependencies.some(item => item.status !== "completed")) {
                return;
            }

            // Check delayed execution
            if (Date.now() < job.availableAt) {
                return;
            }

            this.runningCount++;

            this.executeJob(job);
        });

        const unfinishedJobs = this.jobs.some(job =>
            job.status === "pending" || job.status === "running"
        );

        if (unfinishedJobs) {

            setTimeout(() => {
                this.pump();
            }, 100);

        } else {

            this.started = false;

            displayMessage("All jobs execution finished!");

            if (this.shuttingDown) {
                displayMessage("Graceful shutdown completed!");
            }
        }
    }

    // Execute a job with retry and timeout
    async executeJob(job) {

        job.status = "running";

        this.emit("jobStarted", job);

        displayMessage(job.id + " is running...");

        displayJobs(this.jobs);

        try {

            for (let attempt = 0; attempt <= this.retryLimit; attempt++) {

                if (job.status === "cancelled") {
                    break;
                }

                job.controller = new AbortController();

                let timeoutId;

                try {

                    const taskPromise = job.task(job.controller.signal);

                    let result;

                    if (job.timeout > 0) {

                        const timeoutPromise = new Promise((resolve, reject) => {

                            timeoutId = setTimeout(() => {

                                job.controller.abort();

                                reject(new Error("Job timed out"));

                            }, job.timeout);
                        });

                        result = await Promise.race([
                            taskPromise,
                            timeoutPromise
                        ]);

                    } else {

                        result = await taskPromise;
                    }

                    clearTimeout(timeoutId);

                    if (job.status === "cancelled") {
                        break;
                    }

                    job.result = result;
                    job.status = "completed";

                    this.emit("jobCompleted", job);

                    displayMessage(job.id + " Completed: " + result);

                    break;

                } catch (error) {

                    clearTimeout(timeoutId);

                    if (job.status === "cancelled") {
                        break;
                    }

                    job.error = error.message;

                    if (attempt < this.retryLimit) {

                        job.retryCount++;

                        displayMessage(
                            job.id + " Retrying... Attempt " + job.retryCount
                        );

                    } else {

                        job.status = "failed";

                        this.emit("jobFailed", job);

                        displayMessage(
                            job.id + " Failed: " + job.error
                        );
                    }
                }
            }

        } finally {

            job.controller = null;

            this.runningCount--;

            displayJobs(this.jobs);

            this.pump();
        }
    }

    // Cancel pending or running jobs
    cancelJob(jobId) {

        const job = this.jobs.find(item => item.id === jobId);

        if (!job) {
            displayMessage("Job not found: " + jobId);
            return;
        }

        if (job.status === "pending") {

            job.status = "cancelled";

        } else if (job.status === "running") {

            job.status = "cancelled";

            if (job.controller) {
                job.controller.abort();
            }

        } else {

            displayMessage("This job cannot be cancelled.");
            return;
        }

        this.emit("jobCancelled", job);

        displayMessage(job.id + " has been cancelled.");

        displayJobs(this.jobs);
    }

    // Pause pending job execution
    pause() {

        this.paused = true;

        displayMessage("Scheduler paused.");
    }

    // Resume job execution
    resume() {

        this.paused = false;

        displayMessage("Scheduler resumed.");

        if (this.started) {
            this.pump();
        } else {
            this.start();
        }
    }

    // Get job statistics
    getStats() {

        return {
            total: this.jobs.length,

            pending: this.jobs.filter(job =>
                job.status === "pending"
            ).length,

            running: this.jobs.filter(job =>
                job.status === "running"
            ).length,

            completed: this.jobs.filter(job =>
                job.status === "completed"
            ).length,

            failed: this.jobs.filter(job =>
                job.status === "failed"
            ).length,

            cancelled: this.jobs.filter(job =>
                job.status === "cancelled"
            ).length
        };
    }

    // Graceful shutdown
    shutdown() {

        this.shuttingDown = true;

        displayMessage("Graceful shutdown requested.");

        if (!this.started) {
            this.start();
        }
    }
}

// Create scheduler
const scheduler = new JobScheduler({
    concurrency: 3,
    retryLimit: 2
});

// Register event listeners
scheduler.on("jobStarted", job => {
    displayMessage("Event: " + job.id + " started");
});

scheduler.on("jobCompleted", job => {
    displayMessage("Event: " + job.id + " completed");
});

scheduler.on("jobFailed", job => {
    displayMessage("Event: " + job.id + " failed");
});

scheduler.on("jobCancelled", job => {
    displayMessage("Event: " + job.id + " cancelled");
});

// Register jobs
scheduler.addJob({
    id: "job-1",
    priority: 1,

    task: async (signal) => {
        await wait(2000, signal);
        return "Email sent";
    }
});

scheduler.addJob({
    id: "job-2",
    priority: 5,

    task: async (signal) => {
        await wait(1000, signal);
        throw new Error("Payment failed");
    }
});

scheduler.addJob({
    id: "job-3",
    priority: 3,
    dependsOn: ["job-1"],
    delay: 1000,
    timeout: 5000,

    task: async (signal) => {
        await wait(2000, signal);
        return "Report generated";
    }
});

// Add Pause and Resume buttons
const controls = document.createElement("div");

controls.innerHTML = `
    <button id="pauseButton">Pause</button>
    <button id="resumeButton">Resume</button>
    <button id="statsButton">Show Statistics</button>
`;

document.body.insertBefore(controls, summary);

document.getElementById("pauseButton").addEventListener("click", () => {
    scheduler.pause();
});

document.getElementById("resumeButton").addEventListener("click", () => {
    scheduler.resume();
});

document.getElementById("statsButton").addEventListener("click", () => {

    const stats = scheduler.getStats();

    displayMessage("Job Statistics: " + JSON.stringify(stats));

    console.log("Job Statistics:", stats);
});

// Show registered jobs
displayMessage("All jobs registered successfully.");

displayJobs(scheduler.jobs);

// Start execution
scheduler.start();
