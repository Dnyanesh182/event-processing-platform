// API client for the Event Processing Platform

const API_BASE_URL = process.env.NEXT_PUBLIC_API_URL || 'http://localhost:8080';

interface ApiResponse<T> {
    data?: T;
    error?: string;
    message?: string;
}

interface Event {
    id: string;
    partition: number;
    offset: number;
    timestamp: string;
    received_at: string;
    type: string;
    source: string;
    payload: Record<string, unknown>;
    metadata?: {
        trace_id?: string;
        span_id?: string;
        user_id?: string;
    };
}

interface IngestEventRequest {
    type: string;
    source: string;
    payload: Record<string, unknown>;
    timestamp?: string;
    metadata?: Record<string, string>;
}

interface IngestResponse {
    event_id: string;
    partition: number;
    offset: number;
}

interface QueryEventsResponse {
    events: Event[];
    count: number;
    limit: number;
    offset: number;
}

interface SystemStats {
    timestamp: string;
    queue_depth: number;
    partitions: number;
    active_workers: number;
    pending_tasks: number;
    consumer_lag: number;
}

class ApiClient {
    private baseUrl: string;
    private token: string | null = null;
    private apiKey: string | null = null;

    constructor(baseUrl: string = API_BASE_URL) {
        this.baseUrl = baseUrl;
    }

    setToken(token: string) {
        this.token = token;
    }

    setApiKey(apiKey: string) {
        this.apiKey = apiKey;
    }

    private getHeaders(): HeadersInit {
        const headers: HeadersInit = {
            'Content-Type': 'application/json',
        };

        if (this.token) {
            headers['Authorization'] = `Bearer ${this.token}`;
        }

        if (this.apiKey) {
            headers['X-API-Key'] = this.apiKey;
        }

        return headers;
    }

    private async request<T>(
        method: string,
        path: string,
        body?: unknown
    ): Promise<ApiResponse<T>> {
        try {
            const response = await fetch(`${this.baseUrl}${path}`, {
                method,
                headers: this.getHeaders(),
                body: body ? JSON.stringify(body) : undefined,
            });

            const data = await response.json();

            if (!response.ok) {
                return {
                    error: data.error || 'Request failed',
                    message: data.message,
                };
            }

            return { data };
        } catch (error) {
            return {
                error: 'Network error',
                message: error instanceof Error ? error.message : 'Unknown error',
            };
        }
    }

    // Health endpoints
    async health(): Promise<ApiResponse<{ status: string }>> {
        return this.request('GET', '/health');
    }

    async ready(): Promise<ApiResponse<{ status: string }>> {
        return this.request('GET', '/ready');
    }

    // Event endpoints
    async ingestEvent(event: IngestEventRequest): Promise<ApiResponse<IngestResponse>> {
        return this.request('POST', '/api/v1/events', event);
    }

    async ingestBatch(events: IngestEventRequest[]): Promise<ApiResponse<{ accepted: number; latency_ms: number }>> {
        return this.request('POST', '/api/v1/events/batch', { events });
    }

    async queryEvents(params: {
        start_time?: number;
        end_time?: number;
        source?: string;
        limit?: number;
        offset?: number;
        order?: 'asc' | 'desc';
    }): Promise<ApiResponse<QueryEventsResponse>> {
        const query = new URLSearchParams();
        Object.entries(params).forEach(([key, value]) => {
            if (value !== undefined) {
                query.set(key, String(value));
            }
        });

        return this.request('GET', `/api/v1/events?${query.toString()}`);
    }

    async getEvent(id: string): Promise<ApiResponse<Event>> {
        return this.request('GET', `/api/v1/events/${id}`);
    }

    // Analytics endpoints
    async getThroughput(): Promise<ApiResponse<{
        timestamp: string;
        events_per_sec: number;
        bytes_per_sec: number;
    }>> {
        return this.request('GET', '/api/v1/analytics/throughput');
    }

    async getMetrics(): Promise<ApiResponse<{
        total_events: number;
        avg_latency_ms: number;
        error_rate: number;
    }>> {
        return this.request('GET', '/api/v1/analytics/metrics');
    }

    async getTimeSeries(params: {
        metric: string;
        start_time?: number;
        end_time?: number;
        resolution?: number;
        event_type?: string;
    }): Promise<ApiResponse<{
        metric: string;
        points: Array<{ timestamp: string; value: number }>;
        resolution: number;
    }>> {
        const query = new URLSearchParams();
        Object.entries(params).forEach(([key, value]) => {
            if (value !== undefined) {
                query.set(key, String(value));
            }
        });

        return this.request('GET', `/api/v1/analytics/timeseries?${query.toString()}`);
    }

    // System endpoints
    async getSystemStats(): Promise<ApiResponse<SystemStats>> {
        return this.request('GET', '/api/v1/system/stats');
    }
}

// WebSocket client for real-time updates
class WebSocketClient {
    private ws: WebSocket | null = null;
    private url: string;
    private reconnectAttempts = 0;
    private maxReconnectAttempts = 5;
    private reconnectDelay = 1000;
    private handlers: Map<string, ((data: unknown) => void)[]> = new Map();

    constructor(url: string = 'ws://localhost:8080/ws') {
        this.url = url;
    }

    connect() {
        this.ws = new WebSocket(this.url);

        this.ws.onopen = () => {
            console.log('WebSocket connected');
            this.reconnectAttempts = 0;
        };

        this.ws.onmessage = (event) => {
            try {
                const message = JSON.parse(event.data);
                const handlers = this.handlers.get(message.type) || [];
                handlers.forEach(handler => handler(message.data));
            } catch (error) {
                console.error('Failed to parse WebSocket message:', error);
            }
        };

        this.ws.onclose = () => {
            console.log('WebSocket disconnected');
            this.attemptReconnect();
        };

        this.ws.onerror = (error) => {
            console.error('WebSocket error:', error);
        };
    }

    private attemptReconnect() {
        if (this.reconnectAttempts < this.maxReconnectAttempts) {
            this.reconnectAttempts++;
            console.log(`Reconnecting (attempt ${this.reconnectAttempts})...`);
            setTimeout(() => this.connect(), this.reconnectDelay * this.reconnectAttempts);
        }
    }

    subscribe(topic: string) {
        if (this.ws?.readyState === WebSocket.OPEN) {
            this.ws.send(JSON.stringify({ action: 'subscribe', topic }));
        }
    }

    unsubscribe(topic: string) {
        if (this.ws?.readyState === WebSocket.OPEN) {
            this.ws.send(JSON.stringify({ action: 'unsubscribe', topic }));
        }
    }

    on(type: string, handler: (data: unknown) => void) {
        const handlers = this.handlers.get(type) || [];
        handlers.push(handler);
        this.handlers.set(type, handlers);
    }

    off(type: string, handler: (data: unknown) => void) {
        const handlers = this.handlers.get(type) || [];
        this.handlers.set(type, handlers.filter(h => h !== handler));
    }

    disconnect() {
        if (this.ws) {
            this.ws.close();
            this.ws = null;
        }
    }
}

// Export singleton instances
export const apiClient = new ApiClient();
export const wsClient = new WebSocketClient();

export type {
    Event,
    IngestEventRequest,
    IngestResponse,
    QueryEventsResponse,
    SystemStats,
    ApiResponse,
};
