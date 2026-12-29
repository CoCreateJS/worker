/********************************************************************************
 * Copyright (C) 2026 CoCreate and Contributors.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published
 * by the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program. If not, see <https://www.gnu.org/licenses/>.
 *
 ********************************************************************************/

import { EventEmitter } from 'node:events';
import cluster from 'node:cluster';
import os from 'node:os';
import { removeAwareness } from '@cocreate/utils/awareness';

/**
 * Tracks local Node.js worker processes by logical ID and owns fork, readiness,
 * respawn, and drain coordination.
 * @public
 * @environment server
 */
export class Forks extends Map {
    #emitter = new EventEmitter();
    #exitListener;
    #config = { workers: 0 };
    #deleting = new Set();
    #respawns = new Map();
    #environments = new Map();
    #membershipPersistence = Promise.resolve();
    #starting = false;
    #startupDelay = 1500;

    /**
     * Creates the local worker collection and lifecycle interface.
     * @param {CoCreateServer} server - Reference to parent server instance.
 * @public
 * @environment server
 */
    constructor(server) {
        super();
        this.server = server;
        this.isPrimary = cluster.isPrimary;
        this.awareness = new Map();
        this.workerId = this.isPrimary ? 0 : (parseInt(process.env.WORKER_ID, 10) || 1);
    }

    get isWorker() { return !this.isPrimary || this.#config.workers === 0; }

    #publishMembership(workerState = {}, upcomingWorkerId) {
        if (!this.isPrimary) return Promise.resolve();
        const workerIds = this.#config.workers === 0 ? [0] : [...this.keys()];
        if (upcomingWorkerId != null && !workerIds.includes(upcomingWorkerId))
            workerIds.push(upcomingWorkerId);
        this.server.config?.set?.('workerIds', workerIds);
        this.server.config?.set?.('totalWorkers', workerIds.length);

        if (!this.server.db || typeof this.server.state?.getServerObject !== 'function')
            return Promise.resolve();

        const totalWorkers = upcomingWorkerId == null ? this.size : workerIds.length;
        const payload = this.server.state.getServerObject({ ...workerState, totalWorkers });
        this.#membershipPersistence = this.#membershipPersistence
            .catch(() => {})
            .then(async () => {
                const response = await this.server.db.execute(payload);
                const errors = Array.isArray(response?.error)
                    ? response.error
                    : response?.error
                        ? [response.error]
                        : [];
                if (response?.success === false || errors.length) {
                    throw new Error(errors.map(error => error?.message || String(error)).join('; ') ||
                        'Worker membership update was rejected.');
                }
            })
            .catch(error => {
                console.error('[@cocreate/worker] [PRIMARY] Failed to persist worker count:', error.message);
            });
        return this.#membershipPersistence;
    }


    /** Delegate event listeners without polluting top-level prototype  * @private
 * @environment server
 */
    on(event, listener) { this.#emitter.on(event, listener); return this; }
    once(event, listener) { this.#emitter.once(event, listener); return this; }
    off(event, listener) { this.#emitter.off(event, listener); return this; }
    emit(event, ...args) { return this.#emitter.emit(event, ...args); }

    /**
     * Resolves worker count configuration and assigns worker identity.
     * @param {string|number|boolean} [configuredWorkers] - Fork count; unset uses CPU count, zero runs work in the primary, and negative values reserve CPUs.
 * @private
 * @environment server
 */
    configureWorkers(configuredWorkers) {
        const cpuCount = os.availableParallelism?.() ?? os.cpus().length;
        if (configuredWorkers === undefined || configuredWorkers === null || configuredWorkers === '') {
            this.#config.workers = 0;
        } else if (configuredWorkers === false || configuredWorkers === 'false') {
            this.#config.workers = 0;
        } else {
            const parsedWorkers = Number(configuredWorkers);
            if (!Number.isInteger(parsedWorkers)) {
                throw new TypeError('Worker count must be an integer, false, or unset.');
            }
            this.#config.workers = parsedWorkers < 0 || Object.is(parsedWorkers, -0)
                ? Math.max(0, cpuCount + parsedWorkers)
                : parsedWorkers;
        }

        if (this.isPrimary) this.workerId = 0;

        this.server.workerId = this.workerId;
        this.server.isPrimary = this.isPrimary;
        this.server.isWorker = this.isWorker;
        this.#publishMembership();
    }

    setListening(workerId, isListening) {
        const worker = this.get(workerId);
        if (!worker || this.#deleting.has(workerId)) return;
        worker.isListening = Boolean(isListening);
        if (worker.isListening) this.#resolveWorkerReady(worker);
        this.#publishWorkersReady();
        return worker;
    }

    #resolveWorkerReady(worker) {
        if (!worker.isListening || worker.readyResolved) return;
        worker.readyResolved = true;
        worker.resolveReady?.();
    }

    #publishWorkersReady() {
        if (this.#starting) return;
        if (this.size && [...this.values()].every(item => item.isListening))
            this.server.state?.workersReady?.();
    }

    async #handleWorkerExit(worker, code, signal) {
        console.log(`[@cocreate/worker] [PRIMARY] Worker ${worker.process.pid} exited (Code: ${code}, Signal: ${signal})`);

        let deadWorkerId = null;
        let deadWorkerRecord = null;
        for (let [id, w] of this.entries()) {
            if (w.pid === worker.process.pid) {
                deadWorkerId = id;
                deadWorkerRecord = w;
                super.delete(id);
                break;
            }
        }

        if (deadWorkerId === null) return;
        if (!deadWorkerRecord.readyResolved) {
            deadWorkerRecord.rejectReady?.(new Error(`Worker ${deadWorkerId} exited before becoming ready.`));
            deadWorkerRecord.readyResolved = true;
        }
        await this.#publishMembership({
            [`worker${deadWorkerId}`]: {
                pid: null,
                status: 'stopped',
                isCordoned: false,
                isShedding: false,
                isDraining: false
            }
        });

        for (const organizationId of [...this.awareness.keys()]) {
            removeAwareness(this.awareness, organizationId, deadWorkerId);
        }

        if (this.server.state?.evaluatePrimaryFallback) {
            this.server.state.evaluatePrimaryFallback();
        }

        const explicitlyDeleted = this.#deleting.delete(deadWorkerId);
        if (explicitlyDeleted) this.#environments.delete(deadWorkerId);
        const state = this.server.state;
        const isCordoned = state?.isCordon || state?.isCordoned;

        if (state?.isShuttingDown || state?.isDraining || isCordoned) {
            this.#environments.delete(deadWorkerId);
            console.log(`[@cocreate/worker] [PRIMARY] Worker ${worker.process.pid} removed. Active workers remaining: ${this.size}`);

            if (this.size === 0) {
                console.log("[@cocreate/worker] [PRIMARY] All workers successfully drained.");
                if (state?.isShuttingDown) await state.finalizeShutdown?.();
                if (typeof this.server.state.shutdownCompletionCallback === 'function') {
                    this.server.state.shutdownCompletionCallback();
                } else if (state?.isShuttingDown) {
                    process.exit(0);
                }
            }
            return;
        }

        if (explicitlyDeleted) return;
        const targetId = deadWorkerId;

        this.#respawns.set(targetId, setTimeout(() => {
            this.#respawns.delete(targetId);
            if (this.server.state?.isShuttingDown || this.server.state?.isDraining ||
                this.server.state?.isCordon || this.server.state?.isCordoned) {
                this.#environments.delete(targetId);
                return;
            }
            console.log(`[@cocreate/worker] [PRIMARY] Respawning Worker ${targetId}...`);
            this.#spawn(targetId, this.#environments.get(targetId));
        }, 2000));
    }

    /** Create a worker and return its tracked record. Options are fork environment variables. */
    add(options = {}) {
        if (!options || typeof options !== 'object' || Array.isArray(options)) {
            throw new TypeError('Worker options must be an environment object.');
        }
        let workerId = this.isWorker && this.isPrimary ? this.workerId + 1 : 1;
        while (this.has(workerId) || this.#respawns.has(workerId)) workerId++;
        return this.#spawn(workerId, options);
    }

    /** Patch metadata in place; process identity and readiness remain lifecycle-owned. */
    set(workerId, updates) {
        const record = this.get(workerId);
        if (!record) throw new Error(`Worker ${workerId} is not tracked.`);
        if (!updates || typeof updates !== 'object' || Array.isArray(updates)) {
            throw new TypeError('Worker updates must be an object.');
        }
        for (const [key, value] of Object.entries(updates)) {
            if (['id', 'pid', 'process', 'isListening', '__proto__', 'constructor', 'prototype'].includes(key)) continue;
            record[key] = value;
        }
    }

    /** Request graceful shutdown; retain the record until exit and suppress replacement. */
    delete(workerId) {
        if (this.#respawns.has(workerId)) {
            clearTimeout(this.#respawns.get(workerId));
            this.#respawns.delete(workerId);
            this.#environments.delete(workerId);
        }
        const record = this.get(workerId);
        if (!record) {
            if (this.#environments.has(workerId)) this.#deleting.add(workerId);
            return;
        }
        if (this.#deleting.has(workerId)) return;
        this.#deleting.add(workerId);
        record.isListening = false;
        this.server.state?.evaluatePrimaryFallback?.();
        // Node's native cluster process handle delivers SIGTERM directly; the
        // worker State signal handler performs bounded service cleanup.
        record.process.kill('SIGTERM');
    }

    /** Clear the managed collection through the same worker shutdown lifecycle. */
    clear() {
        for (const id of new Set([...this.keys(), ...this.#respawns.keys()])) this.delete(id);
    }

    #spawn(workerId, options = {}) {
        if (!this.isPrimary) throw new Error('Only the primary can add workers.');
        if (this.has(workerId)) throw new Error(`Worker ${workerId} is already tracked.`);
        if (!this.#exitListener) {
            this.#exitListener = (worker, code, signal) => this.#handleWorkerExit(worker, code, signal);
            cluster.on('exit', this.#exitListener);
        }
        let resolveReady;
        let rejectReady;
        const ready = new Promise((resolve, reject) => {
            resolveReady = resolve;
            rejectReady = reject;
        });
        // A worker added outside initial startup may exit before anyone awaits
        // its readiness promise. Keep that lifecycle rejection handled.
        ready.catch(() => {});
        const record = {
            id: workerId,
            pid: null,
            process: null,
            isListening: false,
            ready,
            resolveReady,
            rejectReady,
            readyResolved: false
        };
        super.set(workerId, record);
        let worker;
        try {
            worker = cluster.fork({
                ...options,
                WORKER_ID: String(workerId),
                serverId: String(this.server.id || ''),
                SERVER_IP: String(this.server.ip || '127.0.0.1'),
                SERVER_DEPLOYMENT: JSON.stringify(this.server.deployment || {}),
            });
        } catch (error) {
            super.delete(workerId);
            this.#publishMembership({
                [`worker${workerId}`]: {
                    pid: null,
                    status: 'stopped',
                    isCordoned: false,
                    isShedding: false,
                    isDraining: false
                }
            });
            throw error;
        }
        record.pid = worker.process.pid;
        record.process = worker;
        worker.on('error', error => {
            console.error(`[@cocreate/worker] [PRIMARY] Error on Worker ${workerId}:`, error.message);
        });
        worker.on('listening', () => this.setListening(workerId, true));
        this.#environments.set(workerId, { ...options });
        this.#publishMembership();
        return record;
    }

    initialState(persistedServer = {}) {
        const state = { totalWorkers: this.size };
        for (let id = 1; id <= Math.max(1, this.#config.workers); id++) {
            state[`worker${id}`] = { pid: null, status: 'stopped', isCordoned: false, isShedding: false, isDraining: false };
        }
        for (const field of Object.keys(persistedServer || {})) {
            if (/^worker[1-9]\d*$/.test(field) && !Object.hasOwn(state, field)) {
                state[`$unset.${field}`] = true;
            }
        }
        return state;
    }

    /**
     * Initializes primary cluster forks and listens for exit signals.
 * @private
 * @environment server
 */
    async fork() {
        if (!this.isPrimary || this.isWorker) return false;

        console.log(`[@cocreate/worker] [PRIMARY] Orchestrator creating ${this.#config.workers} workers.`);

        this.#starting = true;
        try {
            for (let i = 0; i < this.#config.workers; i++) {
                const workerId = i + 1;
                if (this.has(workerId) || this.#respawns.has(workerId)) continue;

                await this.#publishMembership({
                    [`worker${workerId}`]: {
                        pid: null,
                        status: 'starting',
                        isCordoned: false,
                        isShedding: false,
                        isDraining: false
                    }
                }, workerId);
                await new Promise(resolve => setTimeout(resolve, this.#startupDelay));

                const state = this.server.state;
                if (state?.isShuttingDown || state?.isDraining || state?.isCordon || state?.isCordoned) {
                    await this.#publishMembership({
                        [`worker${workerId}`]: {
                            pid: null,
                            status: 'stopped',
                            isCordoned: false,
                            isShedding: false,
                            isDraining: false
                        }
                    });
                    break;
                }

                const worker = this.#spawn(workerId);
                await worker.ready;
                await this.#membershipPersistence;
            }
        } finally {
            this.#starting = false;
        }
        this.#publishWorkersReady();
        return true;
    }
}

export default Forks;
