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

const rootRoute = createRootRouteWithContext<{ queryClient: QueryClient }>()({ component: Outlet });
const homeRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/",
  component: Dashboard,
  loader: ({ context }) =>
    Promise.all([
      context.queryClient.prefetchQuery(dashboardQueries.metrics),
      context.queryClient.prefetchQuery(dashboardQueries.runs),
    ]),
});
const runRoute = createRoute({
  getParentRoute: () => rootRoute,
  path: "/runs/$runId",
  component: RunDetail,
  loader: ({ context, params }) =>
    context.queryClient.prefetchQuery(dashboardQueries.run(params.runId)),
});
const routeTree = rootRoute.addChildren([homeRoute, runRoute]);
export const router = createRouter({ routeTree, context: { queryClient } });
declare module "@tanstack/react-router" {
  interface Register {
    router: typeof router;
  }
}
