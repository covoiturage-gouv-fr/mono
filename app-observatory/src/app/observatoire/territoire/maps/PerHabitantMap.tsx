import type { TerritoryMapProps } from '@/interfaces/observatoire/componentsInterfaces';
import Frame from '@/components/observatoire/Frame';
import DeckMap from '@/components/observatoire/maps/DeckMap';
import { deckTooltip } from '@/components/observatoire/maps/MapTooltip';
import { Config } from '@/config';
import { GetApiUrl } from '@/helpers/api';
import { PER_HABITANT_CLASSES, passengersPerThousand, perHabitantClass, perHabitantTable, perimeterTilesUrl } from '@/helpers/perHabitant';
import { useApi } from '@/hooks/useApi';
import type { OccupationDataInterface } from '@/interfaces/observatoire/dataInterfaces';
import type { PickingInfo } from '@deck.gl/core';
import { MVTLayer } from '@deck.gl/geo-layers';
import { LngLatBoundsLike } from 'maplibre-gl';
import { useCallback, useMemo } from 'react';
import { useDashboardContext } from '../../../../context/DashboardProvider';

const FRANCE: LngLatBoundsLike = [-5.225, 41.333, 9.55, 51.2];
// Territoires hors zone ou sans passager publié : non coloriés, le fond reste lisible autour.
const TRANSPARENT: [number, number, number, number] = [0, 0, 0, 0];

interface PerimeterFeature {
  properties: { code: string };
}

export default function PerHabitantMap({ title, contour, observe }: TerritoryMapProps) {
  const { dashboard } = useDashboardContext();
  const mesh = observe ?? dashboard.params.observe;
  const url = GetApiUrl('occupation', [
    `code=${dashboard.params.code}`,
    `type=${dashboard.params.type}`,
    `observe=${mesh}`,
    `year=${dashboard.params.year}`,
    `direction=both`,
  ]);
  const { data, error, loading } = useApi<OccupationDataInterface[]>(url);
  const byCode = useMemo(
    () => new Map((data ?? []).map((d) => [d.code, { ...d, ratio: passengersPerThousand(d.journeys, d.pop) }])),
    [data],
  );
  const table = useCallback(() => perHabitantTable(data ?? []), [data]);

  if (loading || error !== null || !data?.length) {
    return <Frame title={title} state={loading ? 'loading' : error !== null ? 'error' : 'empty'} />;
  }

  const tiles = perimeterTilesUrl(mesh);
  const layer = new MVTLayer<PerimeterFeature['properties']>({
    id: 'par-habitant',
    data: tiles,
    minZoom: 0,
    maxZoom: 14,
    binary: false,
    pickable: true,
    getFillColor: (f: PerimeterFeature) => {
      const c = perHabitantClass(byCode.get(f.properties.code)?.ratio);
      return c ? ([...c.color, 230] as [number, number, number, number]) : TRANSPARENT;
    },
    getLineColor: [255, 255, 255, 160],
    lineWidthUnits: 'pixels',
    getLineWidth: 0.5,
    updateTriggers: { getFillColor: [byCode] },
  });

  const tooltip = ({ object }: PickingInfo<PerimeterFeature>) => {
    const d = object && byCode.get(object.properties.code);
    return d
      ? deckTooltip({
          title: d.libelle,
          rows: [
            ['Passagers pour 1 000 habitants', d.ratio?.toLocaleString('fr-FR') ?? '—'],
            ['Passagers', Number(d.journeys).toLocaleString('fr-FR')],
            ['Population', d.pop?.toLocaleString('fr-FR') ?? '—'],
          ],
        })
      : null;
  };

  return (
    <DeckMap
      contour={contour}
      title={title}
      tooltip={tooltip}
      mapStyle={Config.get<string>('observatoire.mapStyle')}
      layers={[layer]}
      bounds={FRANCE}
      scrollZoom={false}
      table={table}
      download={{
        data: Array.from(byCode.values()).map((d) => ({ code: d.code, libelle: d.libelle, passagers: d.journeys, population: d.pop, passagers_pour_1000_habitants: d.ratio })),
        filename: 'passagers-par-habitant',
      }}
      legend={[
        {
          title: 'Passagers pour 1 000 habitants',
          type: 'interval',
          classes: PER_HABITANT_CLASSES.map((c) => ({ color: [...c.color], val: c.label, width: 10 })),
          note: 'Population municipale de l’Insee (dernière édition d’Admin Express). Territoires sans passager publié : non coloriés.',
        },
      ]}
    />
  );
}
