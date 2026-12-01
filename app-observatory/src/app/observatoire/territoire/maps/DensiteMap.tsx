import { infobulleDeck } from '@/components/observatoire/maps/Infobulle';
import Cadre from '@/components/observatoire/Cadre';
import DeckMap from '@/components/observatoire/maps/DeckMap';
import { Config } from '@/config';
import { OBSERVATORY_API_URL } from '@/helpers/api';
import { classColor, getLegendClasses, jenks } from '@/helpers/analyse';
import { empriseHexagones } from '@/helpers/map';
import { tableauDensite } from '@/helpers/tableauxCartes';
import { useApi } from '@/hooks/useApi';
import type { DensiteDataInterface } from '@/interfaces/observatoire/dataInterfaces';
import type { PickingInfo } from '@deck.gl/core';
import { H3HexagonLayer } from '@deck.gl/geo-layers';
import { LngLatBoundsLike } from 'maplibre-gl';
import { useCallback, useMemo } from 'react';
import { useDashboardContext } from '../../../../context/DashboardProvider';

// laisse lire les noms de lieux sous les mailles
const OPACITY = 0.8;

export default function DensiteMap({ title }: { title: string }) {
  const { dashboard } = useDashboardContext();
  const mapTitle = title;
  const url = () => {
    const params = [
      `code=${dashboard.params.code}`,
      `type=${dashboard.params.type}`,
      `year=${dashboard.params.year}`,
      `n=8`,
    ];
    switch (dashboard.params.period) {
      case "month":
        params.push(`month=${dashboard.params.month}`);
        break;
      case "trimester":
        params.push(`trimester=${dashboard.params.trimester}`);
        break;
      case "semester":
        params.push(`semester=${dashboard.params.semester}`);
        break;
    }
    return `${OBSERVATORY_API_URL}/location?${params.join("&")}`;
  };
  const { data, error, loading } = useApi<DensiteDataInterface[]>(url());
  const mapStyle = Config.get<string>('observatoire.mapStyle');

  const analyse = useMemo(() => {
    return data ? jenks(
      data,
        'count',
        // rampe validée à OPACITY sur le fond de carte : paliers distincts, classe claire visible
        ['#f8853a', '#e5600f', '#c44a06', '#8f3304', '#5a1c02'],
        [10, 10, 10, 10, 10],
      )
    : [];
  }, [data]);

  const tableau = useCallback(() => tableauDensite(data ?? [], analyse), [data, analyse]);

  const layer = new H3HexagonLayer<DensiteDataInterface>({
    id: 'densite-layer',
    data: data ?? [],
    opacity: OPACITY,
    pickable: true,
    extruded: false,
    stroked: false,
    getHexagon: (d) => d.hex,
    getFillColor: (d) => classColor(d.count, analyse),
  });
  const bounds = useMemo<LngLatBoundsLike | undefined>(
    () => (dashboard.params.code === 'XXXXX' ? [-5.225, 41.333, 9.55, 51.2] : empriseHexagones(data ?? [])),
    [dashboard.params.code, data],
  );
  const tooltip = ({ object }: PickingInfo<DensiteDataInterface>) =>
    object
      ? infobulleDeck({
          titre: 'Maille hexagonale',
          lignes: [['Départs et arrivées', object.count]],
        })
      : null;

  return (
    <>
      {(loading || error !== null || !data?.length) && (
        <Cadre title={title} etat={loading ? "chargement" : error !== null ? "erreur" : "vide"} />
      )}
      {!loading && !error && data && data.length > 0 && (
        <DeckMap 
          title={mapTitle} 
          tooltip={tooltip} 
          mapStyle={mapStyle} 
          layers={[layer]} 
          bounds={bounds} 
          legend={[
            {
              title: 'Départs et arrivées par maille',
              subtitle: "Maille hexagonale d'environ 0,7 km²",
              type: 'interval',
              classes: getLegendClasses(analyse, 'interval'),
              note: 'Chaque trajet compte dans la maille de son départ et dans celle de son arrivée. Classes calculées sur la période affichée.',
              opacity: OPACITY,
            },
          ]}
          scrollZoom={false}
          tableau={tableau}
          download={{ data: data, filename: "densite" }}
        />
      )}
    </>
  );
}
