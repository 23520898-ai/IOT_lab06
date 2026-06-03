import sqlite3
import pandas as pd
import streamlit as st

# Page setup
st.set_page_config(page_title="IoT Attendance Platform", page_icon="🌐", layout="wide")

st.title("🌐 IoT Real-Time Attendance Platform")
st.markdown("---")

# Function to fetch data from SQLite
def load_attendance_data():
    try:
        conn = sqlite3.connect("attendance.db")
        df = pd.read_sql_query("SELECT * FROM attendance ORDER BY id DESC", conn)
        conn.close()
        return df
    except Exception as e:
        st.error(f"Database Error: {e}")
        return pd.DataFrame()

df = load_attendance_data()

if df.empty:
    st.info("💡 No attendance records found yet. Start your Edge Server and Raspberry Pi to stream data!")
else:
    # 1. KPI Metrics Section
    col1, col2, col3 = st.columns(3)
    with col1:
        st.metric(label="Total Check-ins", value=len(df))
    with col2:
        st.metric(label="Unique Students Present", value=df['student_name'].nunique())
    with col3:
        st.metric(label="Monitored Gateways / Rooms", value="Room_101")
        
    st.markdown("---")
    
    # 2. Charts and Logs Layout
    left_chart_col, right_table_col = st.columns([1, 1])
    
    with left_chart_col:
        st.markdown("### 📊 Attendance Frequency per Student")
        # Generate count matrix for chart
        student_counts = df['student_name'].value_counts()
        st.bar_chart(student_counts)
        
    with right_table_col:
        st.markdown("### 📋 Live Activity Logs")
        # Display interactive dataframe
        st.dataframe(df, use_container_width=True, height=300)

st.markdown("---")
# Auto-refresh helper button
if st.button("🔄 Refresh Dashboard"):
    st.rerun()