import type { TerritoryMapProps } from '@/interfaces/observatoire/componentsInterfaces';
import { deckTooltip } from '@/components/observatoire/maps/MapTooltip';
import { flowsTable, linksTable, LinksSort } from '@/helpers/mapTables';
import { monthsOfPeriod } from '@/helpers/mobpro';
import Frame from '@/components/observatoire/Frame';
import DeckMap from '@/components/observatoire/maps/DeckMap';
import { Config } from '@/config';
import { classWidth, getLegendClasses, jenks } from '@/helpers/analysis';
import { GetApiUrl } from '@/helpers/api';
import { useApi } from '@/hooks/useApi';
import type { FluxDataInterface } from '@/interfaces/observatoire/dataInterfaces';
import type { PickingInfo } from '@deck.gl/core';
import { ArcLayer } from '@deck.gl/layers';
import bbox from '@turf/bbox';
import { multiPoint } from '@turf/helpers';
import { LngLatBoundsLike } from 'maplibre-gl';
import { fr } from '@codegouvfr/react-dsfr';
import { SegmentedControl, SegmentedControlProps } from '@codegouvfr/react-dsfr/SegmentedControl';
import { useCallback, useMemo, useRef, useState } from 'react';
import { useDashboardContext } from '../../../../context/DashboardProvider';

// Seuil de diffusion : les flux de moins de 10 passagers ne sont pas affichés.
const PUBLICATION_THRESHOLD = 10;

// Liaisons du tableau affiché d'emblée ; toutes dans le téléchargement et sous la carte.
const TOP_LINKS = 20;

const SORTS: { id: LinksSort; label: string }[] = [
  { id: 'passengers', label: 'Passagers' },
  { id: 'potential', label: 'Fort potentiel' },
];

export default function FluxMap({ title, contour }: TerritoryMapProps) {
  const { dashboard } = useDashboardContext();
  const params = [
    `code=${dashboard.params.code}`,
    `type=${dashboard.params.type}`,
    `observe=${dashboard.params.observe}`,
    `year=${dashboard.params.year}`
  ];
  const url = GetApiUrl('flux', params);
  const { data, error, loading } = useApi<FluxDataInterface[]>(url);
  const mapStyle = Config.get<string>('observatoire.mapStyle');
  const filteredData = useMemo(() => {
    return data ? data.filter(d=>d.passengers >= PUBLICATION_THRESHOLD) : []
  }, [data]);
  const table = useCallback(() => flowsTable(filteredData), [filteredData]);
  const [sort, setSort] = useState<LinksSort>('passengers');
  const months = monthsOfPeriod(dashboard.params.period);
  const links = useMemo(() => linksTable(filteredData, TOP_LINKS, { months, sort }), [filteredData, months, sort]);
  // Sans actifs INSEE (territoire hors recensement), le tri par potentiel n'a pas de sens.
  const hasMobpro = filteredData.some((d) => d.car_workers !== null && d.car_workers !== undefined);
  // Les arcs se lisent mal au-delà de quelques dizaines de liaisons : tableau d'abord.
  const [showMap, setShowMap] = useState(false);
  const refocusToggle = useRef(false);

  const analysis = useMemo(() => {
    return filteredData ? jenks(
      filteredData,
        'passengers',
        ['#000091', '#000091', '#000091', '#000091', '#000091'],
        [1, 3, 6, 12, 24],
      )
    : [];
  }, [filteredData]);

  const layer = new ArcLayer<FluxDataInterface>({
    id: 'flux-layer',
    data: filteredData,
    opacity: 0.3,
    pickable: true,
    getWidth: (d) => classWidth(d.passengers, analysis),
    getSourcePosition: (d) => [d.lng_1, d.lat_1],
    getTargetPosition: (d) => [d.lng_2, d.lat_2],
    getSourceColor: [0, 0, 145],
    getTargetColor: [0, 0, 145],
  });

  const fitBounds = () => {
    const coords = filteredData.map((d) => {
      return [
        [d.lng_1, d.lat_1],
        [d.lng_2, d.lat_2],
      ];
    })
    .reduce((acc, val) => acc.concat(val), []);
    const bounds = dashboard.params.code === 'XXXXX' ? [-5.225, 41.333, 9.55, 51.2] : bbox(multiPoint(coords));
    return  bounds as LngLatBoundsLike;
  };

  const tooltip = ({ object }: PickingInfo<FluxDataInterface>) =>
    object
      ? deckTooltip({
          title: `${object.ter_1} – ${object.ter_2}`,
          rows: [
            ["Passagers transportés", Number(object.passengers)],
            ["Distance parcourue", `${Math.round(Number(object.distance)).toLocaleString('fr-FR')} km`],
          ],
        })
      : null;

  // Dans la barre d'actions du cadre, à la même place en tableau et en carte. Le cadre change
  // à la bascule : le focus clavier est rendu au nouveau bouton.
  const toggle = (
    <button
      ref={(el) => {
        if (el && refocusToggle.current) {
          refocusToggle.current = false;
          el.focus();
        }
      }}
      type="button"
      className={fr.cx('fr-btn', 'fr-btn--tertiary-no-outline', 'fr-btn--sm', 'fr-btn--icon-left', showMap ? 'fr-icon-table-line' : 'fr-icon-map-pin-2-line')}
      aria-pressed={showMap}
      onClick={() => {
        refocusToggle.current = true;
        setShowMap((v) => !v);
      }}
    >
      {showMap ? 'Revenir au tableau' : 'Voir sur la carte'}
    </button>
  );

  return (
    <>
      {(loading || error !== null || !data?.length) && (
        <Frame title={title} state={loading ? "loading" : error !== null ? "error" : "empty"} />
      )}
      {!loading && !error && data && data.length > 0 && !showMap && hasMobpro && (
        <SegmentedControl
          legend="Trier par"
          small
          className={fr.cx('fr-mb-2w')}
          segments={
            SORTS.map(
              (o): SegmentedControlProps.SegmentWithoutIcon => ({
                label: o.label,
                nativeInputProps: { value: o.id, checked: sort === o.id, onChange: () => setSort(o.id) },
              }),
            ) as SegmentedControlProps.Segments
          }
        />
      )}
      {!loading && !error && data && data.length > 0 && !showMap && (
        <Frame
          title={title}
          summary={
            <>
              {sort === 'potential'
                ? `Fort potentiel d’abord : beaucoup d’actifs vont travailler en voiture sur la liaison, peu covoiturent. ${filteredData.length.toLocaleString('fr-FR')} liaisons publiées.`
                : `Les ${Math.min(TOP_LINKS, filteredData.length)} liaisons les plus covoiturées sur ${filteredData.length.toLocaleString('fr-FR')} publiées.`}
              {hasMobpro && (
                <>
                  {' '}
                  Actifs en voiture : recensement INSEE 2023. Actifs covoiturés : passagers du mois à raison de 40
                  trajets par actif (un aller-retour par jour ouvré), masqués sous 200 actifs en voiture. Un ordre de
                  grandeur pour comparer les liaisons entre elles, pas une part de marché.
                </>
              )}
            </>
          }
          table={links}
          tableOnly
          download={{ data: filteredData, filename: "flux" }}
          actions={toggle}
        />
      )}
      {!loading && !error && data && data.length > 0 && showMap && (
        <DeckMap 
          contour={contour}
          title={title} 
          tooltip={tooltip} 
          mapStyle={mapStyle} 
          layers={[layer]} 
          bounds={fitBounds()}
          scrollZoom={false}
          legend={[
            {
              title: title,
              type:'interval',
              classes: getLegendClasses(analysis,'interval')
            }
          ]}
          download={{ data: filteredData, filename: "flux" }}
          table={table}
          actions={toggle}
        />
      )}
    </>
  );
}
