import { fork, ChildProcess } from "child_process";
import { createWriteStream, existsSync, mkdirSync, WriteStream } from "fs";
import { dirname, join } from "path";
import { getLogger } from "./logger";
import { app } from "electron";
import Properties from "../core/Properties";
import http from "http";

// Streaming server configuration
const SERVER_CONFIG = {
    HOST: "127.0.0.1",
    PORT: 11470,
    HEALTH_CHECK_INTERVAL: 30000,  // Check health every 30 seconds
    HEALTH_CHECK_TIMEOUT: 5000,    // 5 second timeout for health checks
    MAX_RESTART_ATTEMPTS: 3,
    RESTART_DELAY: 2000,           // Wait 2 seconds before restart
    STARTUP_DELAY: 500,            // Initial startup delay
} as const;

class StreamingServer {
    private static logger = getLogger("StreamingServer");

    private static streamingServerDir = join(dirname(app.getPath('exe')), "streamingserver");
    private static serverScriptPath = join(this.streamingServerDir, "server.js");
    private static logFilePath = join(Properties.enhancedPath, "stremio-server.log");
    private static ffmpegPath = process.platform == "win32" ? join(this.streamingServerDir, "ffmpeg.exe") : join(this.streamingServerDir, "ffmpeg");
    private static ffprobePath = process.platform == "win32" ? join(this.streamingServerDir, "ffprobe.exe") : join(this.streamingServerDir, "ffprobe");

    // Server state management
    private static childProcess: ChildProcess | null = null;
    private static logStream: WriteStream | null = null;
    private static healthCheckInterval: NodeJS.Timeout | null = null;
    private static restartAttempts = 0;
    private static isShuttingDown = false;

    public static async streamingServerDirExists(): Promise<boolean> {
        if(!existsSync(this.streamingServerDir) || !existsSync(this.serverScriptPath) || !existsSync(this.ffmpegPath) || !existsSync(this.ffprobePath)) {
            return false;
        }

        return true;
    }

    /**
     * Check if the streaming server is responding to requests
     */
    public static checkHealth(): Promise<boolean> {
        return new Promise((resolve) => {
            const req = http.request({
                hostname: SERVER_CONFIG.HOST,
                port: SERVER_CONFIG.PORT,
                path: "/",
                method: "GET",
                timeout: SERVER_CONFIG.HEALTH_CHECK_TIMEOUT,
            }, (res) => {
                resolve(res.statusCode !== undefined && res.statusCode < 500);
            });

            req.on("error", () => resolve(false));
            req.on("timeout", () => {
                req.destroy();
                resolve(false);
            });

            req.end();
        });
    }

    /**
     * Start health monitoring for the streaming server
     */
    private static startHealthMonitoring(): void {
        if (this.healthCheckInterval) {
            clearInterval(this.healthCheckInterval);
        }

        this.healthCheckInterval = setInterval(async () => {
            if (this.isShuttingDown) return;

            const isHealthy = await this.checkHealth();
            
            if (!isHealthy && this.childProcess && !this.childProcess.killed) {
                this.logger.warn("Streaming server health check failed, attempting restart...");
                await this.restart();
            }
        }, SERVER_CONFIG.HEALTH_CHECK_INTERVAL);
    }

    /**
     * Stop health monitoring
     */
    private static stopHealthMonitoring(): void {
        if (this.healthCheckInterval) {
            clearInterval(this.healthCheckInterval);
            this.healthCheckInterval = null;
        }
    }

    /**
     * Restart the streaming server
     */
    private static async restart(): Promise<void> {
        if (this.isShuttingDown) return;

        if (this.restartAttempts >= SERVER_CONFIG.MAX_RESTART_ATTEMPTS) {
            this.logger.error(`Max restart attempts (${SERVER_CONFIG.MAX_RESTART_ATTEMPTS}) reached. Streaming server will not restart.`);
            return;
        }

        this.restartAttempts++;
        this.logger.info(`Restarting streaming server (attempt ${this.restartAttempts}/${SERVER_CONFIG.MAX_RESTART_ATTEMPTS})...`);

        // Kill existing process if running
        if (this.childProcess && !this.childProcess.killed) {
            this.childProcess.kill("SIGTERM");
            this.childProcess = null;
        }

        // Wait before restarting
        await new Promise(resolve => setTimeout(resolve, SERVER_CONFIG.RESTART_DELAY));

        // Start new server instance
        this.spawnServer();
    }

    /**
     * Spawn the streaming server process
     */
    private static spawnServer(): void {
        if (!this.logStream) {
            this.logStream = createWriteStream(this.logFilePath, { flags: "a" });
        }

        this.childProcess = fork(this.serverScriptPath, [], {
            stdio: ["ignore", "pipe", "pipe", "ipc"],
            env: {
                ...process.env,
                FFMPEG_BIN: this.ffmpegPath,
                FFPROBE_BIN: this.ffprobePath,
            },
        });

        if (this.childProcess.stdout && this.logStream) {
            this.childProcess.stdout.pipe(this.logStream);
        }
        if (this.childProcess.stderr && this.logStream) {
            this.childProcess.stderr.pipe(this.logStream);
        }

        this.logger.info("Streaming server started with PID: " + this.childProcess.pid);

        // Handle process exit
        this.childProcess.on("exit", (code, signal) => {
            if (this.isShuttingDown) return;

            this.logger.warn(`Streaming server exited with code ${code}, signal ${signal}`);
            
            // Auto-restart on unexpected exit
            if (code !== 0 && !this.isShuttingDown) {
                this.restart();
            }
        });

        // Handle process errors
        this.childProcess.on("error", (error: NodeJS.ErrnoException) => {
            this.logger.error(`Streaming server error: ${error.message}`);
            if (!this.isShuttingDown) {
                if (error.code === "EADDRINUSE") {
                    this.logger.warn("Port already in use. Assuming another streaming server is running and abandoning restart attempts.");
                    this.shutdown();
                    return;
                }
                this.restart();
            }
        });

        // Reset restart counter on successful start after a delay
        setTimeout(() => {
            if (this.childProcess && !this.childProcess.killed) {
                this.restartAttempts = 0;
            }
        }, 10000);
    }

    public static async start(): Promise<void> {
        if(!existsSync(this.streamingServerDir)) {
            this.logger.warn(`Streaming server directory not found, creating: ${this.streamingServerDir}. You need the following files: server.js, ffmpeg, and ffprobe`);
            mkdirSync(this.streamingServerDir);
        }

        if(!existsSync(this.serverScriptPath)) {
            this.logger.error("Server script not found: " + this.serverScriptPath);
            process.exit(1);
        }

        if(!existsSync(this.ffmpegPath)) {
            this.logger.error(`FFmpeg not found: ${this.ffmpegPath}. Please place ffmpeg in the same directory as the app.`);
        }

        if(!existsSync(this.ffprobePath)) {
            this.logger.error(`FFprobe not found: ${this.ffprobePath}. Please place ffprobe in the same directory as the app.`);
        }

        const alreadyRunning = await this.checkHealth();

        if (alreadyRunning) {
            this.logger.info("A streaming server is already listening on http://127.0.0.1:11470; skipping local spawn.");
            return;
        }

        this.isShuttingDown = false;

        setTimeout(() => {
            this.spawnServer();
            this.startHealthMonitoring();
        }, SERVER_CONFIG.STARTUP_DELAY);

        // Handle app exit
        process.on("exit", () => this.shutdown());
        process.on("SIGINT", () => this.shutdown());
        process.on("SIGTERM", () => this.shutdown());
    }

    /**
     * Gracefully shutdown the streaming server
     */
    public static shutdown(): void {
        if (this.isShuttingDown) return;
        
        this.isShuttingDown = true;
        this.logger.info("Shutting down streaming server...");

        this.stopHealthMonitoring();

        if (this.logStream) {
            this.logStream.end();
            this.logStream = null;
        }

        if (this.childProcess && !this.childProcess.killed) {
            this.childProcess.kill("SIGINT");
            this.childProcess = null;
        }
    }
}

export default StreamingServer;