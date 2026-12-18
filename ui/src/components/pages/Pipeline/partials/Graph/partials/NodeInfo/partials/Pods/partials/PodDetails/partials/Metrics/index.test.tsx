import { useState } from "react";
import { fireEvent, render, screen, waitFor } from "@testing-library/react";
import { MemoryRouter, useLocation } from "react-router-dom";
import { Metrics } from "./index";
import { VertexDetailsContext } from "../../../../../../../../../../../../common/SlidingSidebar/partials/VertexDetails";

import "@testing-library/jest-dom";

const mockUseMetricsDiscoveryDataFetch = jest.fn();

jest.mock(
  "../../../../../../../../../../../../../utils/fetchWrappers/metricsDiscoveryDataFetch",
  () => ({
    useMetricsDiscoveryDataFetch: (props: any) =>
      mockUseMetricsDiscoveryDataFetch(props),
  })
);

jest.mock("./partials/LineChart", () => ({
  __esModule: true,
  default: ({ metric, podName }: { metric: { metric_name: string }; podName?: string }) => (
    <div data-testid={`line-chart-${metric.metric_name}`}>{podName || "vertex-wide"}</div>
  ),
}));

const SearchProbe = () => {
  const location = useLocation();
  return <div data-testid="location-search">{location.search}</div>;
};

const discoveredMetrics = {
  data: [
    {
      metric_name: "rate_a",
      display_name: "Rate A",
      metric_description: "Rate A",
    },
    {
      metric_name: "rate_b",
      display_name: "Rate B",
      metric_description: "Rate B",
    },
  ],
};

const MetricsHarness = ({
  search,
  podName,
  initialExpanded,
  type = "udf",
  vertexSpec,
}: {
  search: string;
  podName?: string;
  initialExpanded?: string[];
  type?: string;
  vertexSpec?: any;
}) => {
  const [expanded, setExpanded] = useState(
    new Set<string>(initialExpanded || [])
  );
  return (
    <MemoryRouter initialEntries={[`/${search}`]}>
      <VertexDetailsContext.Provider
        value={{
          openMetrics: jest.fn(),
          expanded,
          setExpanded,
          presets: undefined,
          setPresets: jest.fn(),
        }}
      >
        <SearchProbe />
        <Metrics
          namespaceId="default"
          pipelineId="demo"
          type={type}
          vertexId="cat"
          podName={podName}
          vertexSpec={vertexSpec}
        />
      </VertexDetailsContext.Provider>
    </MemoryRouter>
  );
};

const renderMetrics = (
  search: string,
  options?: {
    podName?: string;
    initialExpanded?: string[];
    type?: string;
    vertexSpec?: any;
  }
) => render(<MetricsHarness search={search} {...options} />);

const MONO_VERTEX_UDF_ROWS = [
  "MonoVertex UDF Processing Time Latency",
  "MonoVertex UDF Error Rate",
  "MonoVertex UDF Drop Rate",
];
const MONO_VERTEX_TRANSFORMER_ROW =
  "MonoVertex Transformer Processing Time Latency";
const MONO_VERTEX_COMMON_ROW = "MonoVertex Read Time Latency";

const monoVertexDiscoveredMetrics = {
  data: [
    MONO_VERTEX_COMMON_ROW,
    MONO_VERTEX_TRANSFORMER_ROW,
    ...MONO_VERTEX_UDF_ROWS,
  ].map((displayName, i) => ({
    metric_name: `mvtx_metric_${i}`,
    display_name: displayName,
  })),
};

describe("Metrics", () => {
  const writeText = jest.fn();

  beforeEach(() => {
    writeText.mockReset();
    writeText.mockResolvedValue(undefined);
    Object.assign(navigator, {
      clipboard: { writeText },
    });
    mockUseMetricsDiscoveryDataFetch.mockReturnValue({
      metricsDiscoveryData: discoveredMetrics,
      error: undefined,
      loading: false,
    });
  });

  it("restores multiple panels from the URL", async () => {
    renderMetrics(
      "?vertex=cat&vertexTab=metrics&metricPanels=rate_a-panel,rate_b-panel"
    );

    await waitFor(() => {
      expect(screen.getAllByTestId(/^line-chart-/)).toHaveLength(2);
    });
  });

  it("keeps sibling panels in the URL when another panel is expanded", async () => {
    renderMetrics("?vertex=cat&vertexTab=metrics&metricPanels=rate_a-panel");

    await waitFor(() => {
      expect(screen.getByText("Rate A")).toBeInTheDocument();
    });
    fireEvent.click(screen.getByText("Rate B"));
    await waitFor(() => {
      const search = screen.getByTestId("location-search").textContent || "";
      expect(new URLSearchParams(search).get("metricPanels")).toBe(
        "rate_a-panel,rate_b-panel"
      );
    });
  });

  it("renders one copy icon per visible metric row", async () => {
    renderMetrics("?vertex=cat&vertexTab=metrics");

    await waitFor(() => {
      expect(screen.getByTestId("copy-metric-view-rate_a")).toBeInTheDocument();
      expect(screen.getByTestId("copy-metric-view-rate_b")).toBeInTheDocument();
    });
    expect(screen.queryByTestId("copy-view-link")).not.toBeInTheDocument();
  });

  it("copies only the clicked metric without changing the current URL or expanding the panel", async () => {
    renderMetrics(
      "?vertex=cat&vertexTab=metrics&metric=rate_a&metricPanels=rate_a-panel&metricDuration=5m&metricDimension=pod&metricFilter=pod:cat-0"
    );

    await waitFor(() => {
      expect(screen.getByTestId("copy-metric-view-rate_b")).toBeInTheDocument();
    });
    fireEvent.click(screen.getByTestId("copy-metric-view-rate_b"));

    await waitFor(() => {
      const copied = writeText.mock.calls[0][0] as string;
      const copiedParams = new URLSearchParams(copied.split("?")[1] || "");
      expect(copiedParams.get("vertexTab")).toBe("metrics");
      expect(copiedParams.get("metric")).toBe("rate_b");
      expect(copiedParams.get("metricPanels")).toBe("rate_b-panel");
      expect(copiedParams.get("metricDuration")).toBe("5m");
      expect(copiedParams.get("metricDimension")).toBe("pod");
      expect(copiedParams.get("metricFilter")).toBe("pod:cat-0");
      expect(screen.getByTestId("location-search")).toHaveTextContent(
        "metric=rate_a"
      );
      expect(screen.getByTestId("location-search")).toHaveTextContent(
        "metricDuration=5m"
      );
      expect(screen.getAllByTestId(/^line-chart-/)).toHaveLength(1);
      expect(screen.getByTestId("copy-metric-view-rate_b")).toHaveAttribute(
        "aria-label",
        "Copy Rate B view copied"
      );
      expect(screen.getByTestId("copy-metric-view-rate_a")).toHaveAttribute(
        "aria-label",
        "Copy Rate A view"
      );
    });
  });

  it("preserves the active metric controls when copying that same row", async () => {
    renderMetrics(
      "?vertex=cat&vertexTab=metrics&metric=rate_a&metricPanels=rate_a-panel&metricDuration=5m&metricFilter=pod:cat-0"
    );

    await waitFor(() => {
      expect(screen.getByTestId("copy-metric-view-rate_a")).toBeInTheDocument();
    });
    fireEvent.click(screen.getByTestId("copy-metric-view-rate_a"));

    await waitFor(() => {
      const copied = writeText.mock.calls[0][0] as string;
      const copiedParams = new URLSearchParams(copied.split("?")[1] || "");
      expect(copiedParams.get("metric")).toBe("rate_a");
      expect(copiedParams.get("metricPanels")).toBe("rate_a-panel");
      expect(copiedParams.get("metricDuration")).toBe("5m");
      expect(copiedParams.get("metricFilter")).toBe("pod:cat-0");
    });
  });

  it("passes a restored pod name into the chart", async () => {
    renderMetrics("?vertex=cat&vertexTab=metrics&pod=cat-0", {
      podName: "cat-0",
      initialExpanded: ["rate_a-panel"],
    });

    expect(await screen.findByTestId("line-chart-rate_a")).toHaveTextContent("cat-0");
  });

  it("shows end-to-end and UDF latency for UDF vertices", async () => {
    mockUseMetricsDiscoveryDataFetch.mockReturnValue({
      metricsDiscoveryData: {
        data: [
          {
            metric_name: "forwarder_processing_time_bucket",
            display_name: "Vertex Processing Time Latency",
          },
          {
            metric_name: "forwarder_udf_processing_time_bucket",
            display_name: "UDF Processing Time Latency",
          },
        ],
      },
      error: undefined,
      loading: false,
    });

    renderMetrics(
      "?vertex=cat&vertexTab=metrics&metricPanels=forwarder_processing_time_bucket-panel"
    );

    expect(await screen.findByText("Vertex Processing Time Latency")).toBeInTheDocument();
    expect(screen.getByText("UDF Processing Time Latency")).toBeInTheDocument();
    expect(screen.getByTestId("line-chart-forwarder_processing_time_bucket")).toBeInTheDocument();
  });

  it("keeps UDF-only latency hidden for source vertices", async () => {
    mockUseMetricsDiscoveryDataFetch.mockReturnValue({
      metricsDiscoveryData: {
        data: [
          {
            metric_name: "forwarder_processing_time_bucket",
            display_name: "Vertex Processing Time Latency",
          },
          {
            metric_name: "forwarder_udf_processing_time_bucket",
            display_name: "UDF Processing Time Latency",
          },
        ],
      },
      error: undefined,
      loading: false,
    });

    renderMetrics("?vertex=in&vertexTab=metrics", { type: "source" });

    expect(await screen.findByText("Vertex Processing Time Latency")).toBeInTheDocument();
    expect(screen.queryByText("UDF Processing Time Latency")).not.toBeInTheDocument();
  });

  describe("MonoVertex stage metrics", () => {
    const source = { generator: { rpu: 5 } };
    const sink = { log: {} };
    const udf = { container: { image: "map-cat" } };
    const transformer = { container: { image: "mapt" } };

    const renderMonoVertex = (vertexSpec?: any) => {
      mockUseMetricsDiscoveryDataFetch.mockReturnValue({
        metricsDiscoveryData: monoVertexDiscoveredMetrics,
        error: undefined,
        loading: false,
      });
      renderMetrics("?vertex=mvtx&vertexTab=metrics", {
        type: "monoVertex",
        vertexSpec,
      });
    };

    const expectRows = (udfShown: boolean, transformerShown: boolean) => {
      MONO_VERTEX_UDF_ROWS.forEach((row) =>
        udfShown
          ? expect(screen.getByText(row)).toBeInTheDocument()
          : expect(screen.queryByText(row)).not.toBeInTheDocument()
      );
      if (transformerShown) {
        expect(screen.getByText(MONO_VERTEX_TRANSFORMER_ROW)).toBeInTheDocument();
      } else {
        expect(
          screen.queryByText(MONO_VERTEX_TRANSFORMER_ROW)
        ).not.toBeInTheDocument();
      }
    };

    it("hides UDF and transformer metrics for a source and sink only spec", async () => {
      renderMonoVertex({ source, sink });
      expect(await screen.findByText(MONO_VERTEX_COMMON_ROW)).toBeInTheDocument();
      expectRows(false, false);
    });

    it("shows only UDF metrics when the spec has a UDF", async () => {
      renderMonoVertex({ source, sink, udf });
      expect(await screen.findByText(MONO_VERTEX_COMMON_ROW)).toBeInTheDocument();
      expectRows(true, false);
    });

    it("shows only the transformer metric when the source has a transformer", async () => {
      renderMonoVertex({ source: { ...source, transformer }, sink });
      expect(await screen.findByText(MONO_VERTEX_COMMON_ROW)).toBeInTheDocument();
      expectRows(false, true);
    });

    it("shows UDF and transformer metrics when the spec has both", async () => {
      renderMonoVertex({ source: { ...source, transformer }, sink, udf });
      expect(await screen.findByText(MONO_VERTEX_COMMON_ROW)).toBeInTheDocument();
      expectRows(true, true);
    });

    it("shows every metric when neither spec nor pod is known", async () => {
      renderMonoVertex(undefined);
      expect(await screen.findByText(MONO_VERTEX_COMMON_ROW)).toBeInTheDocument();
      expectRows(true, true);
    });
  });
});
