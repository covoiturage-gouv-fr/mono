import type { TerritoryMapProps } from '@/interfaces/observatoire/componentsInterfaces';
import Frame from '@/components/observatoire/Frame';
import DeckMap from '@/components/observatoire/maps/DeckMap';
import { deckTooltip } from '@/components/observatoire/maps/MapTooltip';
import { Config } from '@/config';
import { OBSERVATORY_API_URL } from '@/helpers/api';
import { EDGE_CLASSES, EDGE_HALO, EDGE_HALO_COLOR, edgeClass, edgeTilesUrl } from '@/helpers/edgeFlows';
import { hexagonsExtent } from '@/helpers/map';
import { useApi } from '@/hooks/useApi';
import type { DensityDataInterface } from '@/interfaces/observatoire/dataInterfaces';
import type { PickingInfo } from '@deck.gl/core';
import { MVTLayer } from '@deck.gl/geo-layers';
import { LngLatBoundsLike } from 'maplibre-gl';
import { useMemo } from 'react';
import { useDashboardContext } from '../../../../context/DashboardProvider';

const FRANCE: LngLatBoundsLike = [-5.225, 41.333, 9.55, 51.2];

interface EdgeFeature {
  properties: { flow_class: number };
}

const LIMITS =
  'Chaque trajet est affecté au plus court chemin routier entre sa commune de départ et sa commune d’arrivée, ' +
  'sans la portion à l’intérieur de ces deux communes : le trafic interne à une commune n’apparaît pas. ' +
  'Réseau OpenStreetMap de décembre 2023, coupé à la frontière. Tronçons d’au moins 10 trajets.';

export default function EdgeFlowsMap({ title, contour }: TerritoryMapProps) {
  const { dashboard } = useDashboardContext();
  const { code, type, year, month, period } = dashboard.params;
  const tiles = edgeTilesUrl(period, year, month);
  const wholeYear = period === 'trimester' || period === 'semester';
  const mapStyle = Config.get<string>('observatoire.mapStyle');

  // Carte nationale cadrée sur le territoire : l'emprise vient de sa carte de densité (même route, en cache).
  const national = code === 'XXXXX';
  const locationUrl =
    tiles && !national
      ? `${OBSERVATORY_API_URL}/location?${new URLSearchParams({ code, type, year: String(year), n: '8', ...(period === 'month' && month ? { month: String(month) } : {}) })}`
      : null;
  const location = useApi<DensityDataInterface[]>(locationUrl);
  const bounds = useMemo(
    () => (national ? FRANCE : (hexagonsExtent(location.data ?? []) ?? FRANCE)),
    [national, location.data],
  );

  if (location.loading) return <Frame title={title} state="loading" />;

  const common = {
    data: tiles,
    minZoom: 0,
    maxZoom: 14,
    // Entités GeoJSON plutôt que binaires : les accesseurs lisent flow_class dans properties.
    binary: false,
    lineWidthUnits: 'pixels' as const,
    lineCapRounded: true,
    lineJointRounded: true,
  };
  const halo = new MVTLayer<EdgeFeature['properties']>({
    ...common,
    id: 'troncons-halo',
    pickable: false,
    getLineColor: EDGE_HALO_COLOR,
    getLineWidth: (f: EdgeFeature) => edgeClass(f.properties.flow_class).width + EDGE_HALO,
    updateTriggers: { getLineWidth: [tiles] },
  });
  const layer = new MVTLayer<EdgeFeature['properties']>({
    ...common,
    id: 'troncons-layer',
    pickable: true,
    getLineColor: (f: EdgeFeature) => [...edgeClass(f.properties.flow_class).color, 255] as [number, number, number, number],
    getLineWidth: (f: EdgeFeature) => edgeClass(f.properties.flow_class).width,
    updateTriggers: { getLineColor: [tiles], getLineWidth: [tiles] },
  });

  const tooltip = ({ object }: PickingInfo<EdgeFeature>) =>
    object
      ? deckTooltip({
          title: 'Tronçon de route',
          rows: [['Trajets covoiturés', edgeClass(object.properties.flow_class).label]],
        })
      : null;

  return (
    <DeckMap
      contour={contour}
      title={title}
      tooltip={tooltip}
      mapStyle={mapStyle}
      layers={[halo, layer]}
      bounds={bounds}
      scrollZoom={false}
      table={{
        headers: [wholeYear ? `Trajets covoiturés sur l’année ${year} entière` : 'Trajets covoiturés sur la période', 'Couleur et épaisseur'],
        rows: EDGE_CLASSES.map((c, i) => [c.label, `classe ${i + 1} sur ${EDGE_CLASSES.length}, du bleu clair et fin au bleu foncé et épais`]),
      }}
      legend={[
        {
          title: 'Trajets covoiturés par tronçon',
          subtitle: wholeYear
            ? `Année ${year} entière (pas de calcul au trimestre ni au semestre), deux sens de circulation additionnés`
            : 'Deux sens de circulation additionnés',
          type: 'interval',
          classes: EDGE_CLASSES.map((c) => ({ color: [...c.color], val: c.label, width: c.width * 2 })),
          note: LIMITS,
        },
      ]}
    />
  );
}
