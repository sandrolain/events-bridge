import {
  createRootRouteWithContext,
  createRoute,
  createRouter,
  Outlet,
} from "@tanstack/react-router";
import type { QueryClient } from "@tanstack/react-query";
import { dashboardQueries } from "./api";
import { queryClient } from "./queryClient";
import { Dashboard } from "./views/Dashboard";
import { RunDetail } from "./views/RunDetail";
import { ComponentLogs } from "./views/ComponentLogs";
import { Runs } from "./views/Runs";
import { Components } from "./views/Components";
import { DeadEvents } from "./views/DeadEvents";
import { validateRunSearch } from "./run-filters";
export { validateRunSearch } from "./run-filters";
export type { RunSearch } from "./run-filters";

const rootRoute = createRootRouteWithContext<{ queryClient: QueryClient }>()({ component: Outlet });
const homeRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/",
  component: Dashboard,
  loader: ({ context }) =>
    Promise.all([
      context.queryClient.prefetchQuery(dashboardQueries.metrics),
      context.queryClient.prefetchQuery(dashboardQueries.runs()),
    ]),
});
const runRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/runs/$runId",
  component: RunDetail,
  loader: ({ context, params }) =>
    context.queryClient.prefetchQuery(dashboardQueries.run(params.runId)),
});
const runsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/runs",
  validateSearch: validateRunSearch,
  component: Runs,
});
const componentsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/components",
  component: Components,
});
const deadEventsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/dead-events",
  component: DeadEvents,
});
const componentLogsRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/components/$componentId",
  component: ComponentLogs,
});
const routeTree = rootRoute.addChildren([
  homeRoute,
  runsRoute,
  runRoute,
  componentsRoute,
  deadEventsRoute,
  componentLogsRoute,
]);
export const router = createRouter({ routeTree, context: { queryClient } });
declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
}
