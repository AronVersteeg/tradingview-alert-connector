import express from 'express';
import controller, { tradingStartupHold } from './controllers/index';
import * as Sentry from '@sentry/node';
import * as Tracing from '@sentry/tracing';
import { CaptureConsole as CaptureConsoleIntegration } from '@sentry/integrations';
import helmet from 'helmet';
import 'dotenv/config';
import { RuntimeHealth } from './services/runtimeHealth';

const app: express.Express = express();
const port = process.env.PORT || 3000;
const runtimeHealth = new RuntimeHealth();

app.use(helmet());
app.get('/healthz', (_req, res) => {
  res.setHeader('Cache-Control', 'no-store');
	const tradingStartup = tradingStartupHold.status();
	res.json({ ...runtimeHealth.snapshot(), ...(tradingStartup ? { tradingStartup } : {}) });
});

if (process.env.SENTRY_DNS) {
	Sentry.init({
		dsn: process.env.SENTRY_DNS,
		integrations: [
			// enable HTTP calls tracing
			new Sentry.Integrations.Http({ tracing: true }),
			// enable Express.js middleware tracing
			new Tracing.Integrations.Express({ app }),
			new CaptureConsoleIntegration({
				// array of methods that should be captured
				// defaults to ['log', 'info', 'warn', 'error', 'debug', 'assert']
				levels: ['error']
			})
		],

		// Set tracesSampleRate to 1.0 to capture 100%
		// of transactions for performance monitoring.
		// We recommend adjusting this value in production
		tracesSampleRate: 1.0
	});

	app.use(Sentry.Handlers.requestHandler());
	app.use(Sentry.Handlers.tracingHandler());

	console.log('initialized Sentry.io');
}

app.use(express.json());
app.use(express.urlencoded({ extended: true }));

app.use('/', controller);

if (process.env.SENTRY_DNS) {
	app.use(Sentry.Handlers.errorHandler());
}

const server = app.listen(port, () => {
	runtimeHealth.start();
	console.log(`TV-Connector web server listening on port ${port}`);
});
server.once('close', () => runtimeHealth.stop());
