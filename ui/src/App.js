import React, { useState } from 'react';
import './App.css';

function App() {
  const [searchQuery, setSearchQuery] = useState('');
  const [users, setUsers] = useState([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState(null);

  const searchUsers = async (query) => {
    if (!query.trim()) {
      setUsers([]);
      return;
    }

    setLoading(true);
    setError(null);

    try {
      const response = await fetch('/users/_search', {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'Authorization': 'ApiKey TTA4Vlg1c0JBckdIcUpIdDNxN2g6dXZRWDZRUE1PZVpvcUlRcjduVXVRdw=='
        },
        body: JSON.stringify({
          query: {
            multi_match: {
              query: query,
              fields: ['first_name', 'last_name'],
              fuzziness: 'AUTO'
            }
          }
        })
      });

      if (!response.ok) {
        throw new Error('Search failed');
      }

      const data = await response.json();
      const userResults = data.hits.hits.map(hit => ({
        id: hit._id,
        ...hit._source
      }));
      
      setUsers(userResults);
    } catch (err) {
      setError('Failed to search users. Please try again.');
      console.error('Search error:', err);
    } finally {
      setLoading(false);
    }
  };

  const handleSearch = (e) => {
    const value = e.target.value;
    setSearchQuery(value);
    searchUsers(value);
  };

  return (
    <div className="App">
      <div className="container">
        <h1>User Search</h1>
        
        <div className="search-box">
          <input
            type="text"
            placeholder="Search by first name or last name..."
            value={searchQuery}
            onChange={handleSearch}
            className="search-input"
          />
        </div>

        {loading && <div className="loading">Searching...</div>}
        
        {error && <div className="error">{error}</div>}

        {users.length > 0 && (
          <div className="results">
            <h2>Results ({users.length})</h2>
            <div className="user-list">
              {users.map(user => (
                <div key={user.id} className="user-card">
                  <div className="user-name">
                    {user.first_name} {user.last_name}
                  </div>
                  <div className="user-email">{user.email}</div>
                  <div className="user-id">ID: {user.id}</div>
                </div>
              ))}
            </div>
          </div>
        )}

        {!loading && searchQuery && users.length === 0 && (
          <div className="no-results">No users found</div>
        )}
      </div>
    </div>
  );
}

export default App;
