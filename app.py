from flask import Flask
import sqlite3

app = Flask(__name__)

@app.route("/")

def home():

    conn = sqlite3.connect("attendance.db")

    cursor = conn.cursor()

    cursor.execute("""
    SELECT * FROM attendance
    ORDER BY id DESC
    """)

    data = cursor.fetchall()

    html = """
    <h1>IoT Attendance Platform</h1>

    <table border=1 cellpadding=10>
        <tr>
            <th>ID</th>
            <th>Name</th>
            <th>Room</th>
            <th>Timestamp</th>
        </tr>
    """

    for row in data:

        html += f"""
        <tr>
            <td>{row[0]}</td>
            <td>{row[1]}</td>
            <td>{row[2]}</td>
            <td>{row[3]}</td>
        </tr>
        """

    html += "</table>"

    conn.close()

    return html

if __name__ == "__main__":

    app.run(debug=True)

