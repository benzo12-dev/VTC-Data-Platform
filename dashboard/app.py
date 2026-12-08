"""VTC analytics dashboard — read-only BigQuery, local Streamlit app."""
import os
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from google.cloud import bigquery

PROJECT = os.getenv('GCP_PROJECT_ID', 'vtc-projet-516813')
DATASET = 'vtc_analytics'
st.set_page_config(page_title='VTC Analytics Platform', page_icon='🚕', layout='wide')
st.markdown('''<style>
[data-testid="stMetric"] {border:1px solid #64748b55;border-radius:12px;padding:16px;}
.block-container {padding-top:2rem;max-width:1500px;}
</style>''', unsafe_allow_html=True)

@st.cache_data(ttl=300, show_spinner='Lecture des tables analytiques BigQuery…')
def load_data():
    client = bigquery.Client(project=PROJECT, location='US')
    frames = []
    for table in ('kpi_daily', 'kpi_zone_hour'):
        config = bigquery.QueryJobConfig(maximum_bytes_billed=100_000_000)
        df = client.query(f'SELECT * FROM `{PROJECT}.{DATASET}.{table}`', job_config=config).result().to_dataframe(create_bqstorage_client=False)
        df['date_key'] = pd.to_datetime(df['date_key']).dt.date
        for col in df.columns:
            if col not in ('date_key','pickup_zone_id','zone_name','city','time_band'):
                df[col] = pd.to_numeric(df[col], errors='raise')
        frames.append(df)
    return frames

def ratio(n, d, scale=1):
    return n / d * scale if d else None

def fmt(v, digits=0, unit=''):
    if v is None or pd.isna(v):
        return '—'
    return f'{v:,.{digits}f}'.replace(',', ' ').replace('.', ',') + unit

st.title('🚕 VTC Analytics Platform')
st.caption('Montréal • Performance opérationnelle, financière et qualité GPS • Données synthétiques')
with st.sidebar:
    st.header('Filtres & données')
    if st.button('Actualiser depuis BigQuery'):
        load_data.clear()
    st.caption('Cache de 5 minutes. Actualisation lors d’une interaction ou via le bouton. Lecture seule des tables dbt.')
try:
    daily, zone = load_data()
except Exception as exc:
    st.error(f'Connexion ou lecture BigQuery impossible : {exc}')
    st.stop()
if daily.empty:
    st.warning('La table kpi_daily est vide.')
    st.stop()
lo, hi = daily.date_key.min(), daily.date_key.max()
with st.sidebar:
    dates = st.date_input('Période (Toronto)', (lo, hi), min_value=lo, max_value=hi)
if not isinstance(dates, (tuple,list)) or len(dates) != 2:
    st.info('Sélectionne les deux dates de la période.')
    st.stop()
a,b = dates
d = daily[daily.date_key.between(a,b)].sort_values('date_key').copy()
z = zone[zone.date_key.between(a,b)].copy()
if d.empty:
    st.warning('Aucune donnée pour cette période.')
    st.stop()
s = d.select_dtypes(include='number').sum()
st.subheader('Indicateurs globaux')
st.caption('Tous les indicateurs ci-dessous suivent la période sélectionnée. Les taux et moyennes sont pondérés par leurs dénominateurs.')
metrics = [
 ('Demandes de courses',fmt(s.total_rides)),
 ('Revenus encaissés',fmt(s.captured_revenue,2,' $ CAD')),
 ('Taux d’annulation',fmt(ratio(s.cancelled_rides,s.total_rides,100),2,' %')),
 ('Durée moyenne',fmt(ratio(s.total_duration_seconds,s.duration_count,1/60),2,' min')),
 ('Distance moyenne',fmt(ratio(s.total_distance_km,s.distance_count),2,' km')),
 ('Panier moyen encaissé',fmt(ratio(s.captured_revenue,s.paid_rides),2,' $ CAD')),
 ('Gains des chauffeurs',fmt(s.driver_earnings,2,' $ CAD')),
 ('Paiements réussis',fmt(ratio(s.captured_payments,s.payment_attempts,100),2,' %')),
 ('Taux d’anomalies GPS',fmt(ratio(s.gps_anomalies,s.gps_points,100),6,' %')),
]
for i in range(0,len(metrics),3):
    for col,(label,value) in zip(st.columns(3),metrics[i:i+3]):
        col.metric(label,value)
st.caption(f'{fmt(s.gps_points)} positions GPS au total • {fmt(s.gps_anomalies)} anomalies • {fmt(s.completed_rides)} courses terminées')

def chart(fig):
    fig.update_layout(margin=dict(l=15,r=15,t=45,b=15),legend_title_text='')
    st.plotly_chart(fig, use_container_width=True)

ops, finance, geo, quality = st.tabs(['Activité','Finances','Zones & horaires','Qualité GPS'])
with ops:
    long = d.melt(id_vars='date_key',value_vars=['total_rides','completed_rides','cancelled_rides'],var_name='statut',value_name='courses')
    long['statut'] = long.statut.map({'total_rides':'Demandes','completed_rides':'Terminées','cancelled_rides':'Annulées'})
    chart(px.line(long,x='date_key',y='courses',color='statut',title='Évolution quotidienne des courses',labels={'date_key':'Date','courses':'Courses'}))
    c1,c2=st.columns(2)
    with c1:
        chart(px.pie(names=['Terminées','Annulées','Autres statuts'],values=[s.completed_rides,s.cancelled_rides,max(0,s.total_rides-s.completed_rides-s.cancelled_rides)],hole=.55,title='Répartition des statuts'))
    with c2:
        chart(px.line(d,x='date_key',y='avg_duration_minutes',title='Durée moyenne quotidienne',labels={'date_key':'Date','avg_duration_minutes':'Minutes'}))
with finance:
    chart(px.line(d,x='date_key',y=['captured_revenue','driver_earnings'],title='Revenus encaissés et gains chauffeurs',labels={'date_key':'Date','value':'CAD','variable':'Indicateur'}))
    chart(px.line(d,x='date_key',y='avg_paid_fare',title='Panier moyen quotidien',labels={'date_key':'Date','avg_paid_fare':'CAD'}))
    st.caption('Revenus encaissés bruts, sans déduction des remboursements. Les gains chauffeurs correspondent aux courses terminées.')
with geo:
    st.subheader('KPI 9 — Demande par zone et heure')
    st.caption('Les filtres de zone et d’heure affectent uniquement cet onglet.')
    z['zone_name']=z.zone_name.fillna('Non renseignée')
    opts=sorted(z.zone_name.unique().tolist())
    selected=st.multiselect('Zones de départ',opts,default=opts)
    hours=st.slider('Heures locales',0,23,(0,23))
    z=z[z.zone_name.isin(selected)&z.hour_key.between(*hours)]
    if z.empty:
        st.info('Aucune demande pour ces filtres.')
    else:
        heat=z.pivot_table(index='zone_name',columns='hour_key',values='total_rides',aggfunc='sum',fill_value=0).reindex(columns=range(hours[0],hours[1]+1),fill_value=0)
        chart(px.imshow(heat,aspect='auto',color_continuous_scale='Blues',title='Carte thermique des demandes',labels={'x':'Heure locale','y':'Zone','color':'Courses'}))
        chart(px.bar(z.groupby('zone_name',as_index=False).total_rides.sum().sort_values('total_rides'),x='total_rides',y='zone_name',orientation='h',title='Demandes par zone',labels={'total_rides':'Courses','zone_name':'Zone'}))
        st.download_button('Exporter zones et heures (CSV)',z.to_csv(index=False).encode('utf-8-sig'),'vtc_zones_heures.csv','text/csv')
with quality:
    chart(px.line(d,x='date_key',y='gps_points',title='Positions GPS par jour',labels={'date_key':'Date','gps_points':'Positions'}))
    chart(px.bar(d,x='date_key',y='gps_anomalies',title='Anomalies GPS isolées',labels={'date_key':'Date','gps_anomalies':'Anomalies'}))
    st.caption('Le dénominateur GPS inclut les positions nettoyées et les anomalies. Les dates GPS sont celles des événements, les dates des courses celles des demandes.')
st.divider()
with st.expander('Données quotidiennes et export'):
    st.dataframe(d,use_container_width=True,hide_index=True)
    st.download_button('Exporter les KPI (CSV)',d.to_csv(index=False).encode('utf-8-sig'),'vtc_kpi_daily.csv','text/csv')
st.caption(f'Source : {PROJECT}.{DATASET} • dbt → BigQuery → Streamlit')
